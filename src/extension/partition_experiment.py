#!/usr/bin/env python3
"""Extension: how does the number of partitions affect Spark MLlib throughput?

Trains TF-IDF + Logistic Regression on SANAD with repartition(N) for each N and
records training time and classification throughput (articles/second).

Usage (inside the master container):
    spark-submit --master spark://master:7077 src/extension/partition_experiment.py \
        --data-dir data/raw/Khaleej --partitions 2 4 8 16 --warmup 1 --repeats 3

Measurement design:
  * --warmup W : W runs per N that are executed and DISCARDED (JVM / executor start-up).
  * --repeats R: R runs per N that are MEASURED. Use an odd R so the median is a real sample.
  * Every measured run is written to <out>_runs.csv; <out> holds median/min/max/stdev per N.
  * Same split (seed 42) for every N, so only the partition count changes.
  * Data is cached and materialized BEFORE timing (cache is a project requirement, so it is
    not counted as part of the extension).
  * On data/sample the test set has only ~42 articles, so the throughput is noise; use the
    full data (data/raw/Khaleej) for real numbers.
"""
import argparse
import csv
import statistics
import sys
import time
from pathlib import Path

METRICS = ("train_s", "classify_s", "articles_per_s", "accuracy")


def summarize(n_parts: int, runs: list) -> dict:
    """Aggregate the MEASURED runs of one partition count (pure function, unit-tested)."""
    if not runs:
        raise ValueError("no measured runs: --repeats must be >= 1")
    out = {"partitions": n_parts, "n_runs": len(runs),
           "n_train": runs[0]["n_train"], "n_test": runs[0]["n_test"]}
    for m in METRICS:
        vals = [r[m] for r in runs]
        out[f"{m}_median"] = round(statistics.median(vals), 4)
        out[f"{m}_min"] = round(min(vals), 4)
        out[f"{m}_max"] = round(max(vals), 4)
        out[f"{m}_stdev"] = round(statistics.stdev(vals), 4) if len(vals) > 1 else 0.0
    return out


def load(spark, data_dir: str):
    from pyspark.sql import functions as F
    path = str(Path(data_dir).resolve())  # absolute: driver and workers share the /app volume
    df = spark.read.text(f"{path}/*/*.txt", wholetext=True)
    return df.select(
        F.col("value").alias("text"),
        F.regexp_extract(F.input_file_name(), r"/([^/]+)/[^/]+\.txt$", 1).alias("category"),
    )


def build_pipeline():
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer, StringIndexer
    return Pipeline(stages=[
        StringIndexer(inputCol="category", outputCol="label"),
        # split on anything that is not a letter (keeps Arabic letters intact)
        RegexTokenizer(inputCol="text", outputCol="tokens", pattern="[^\\p{L}]+", gaps=True),
        HashingTF(inputCol="tokens", outputCol="tf", numFeatures=1 << 16),
        IDF(inputCol="tf", outputCol="features"),
        LogisticRegression(maxIter=20, featuresCol="features", labelCol="label"),
    ])


def run_once(train, test, n_parts: int, tag: str):
    from pyspark.ml.evaluation import MulticlassClassificationEvaluator
    tr = train.repartition(n_parts).cache()
    te = test.repartition(n_parts).cache()
    n_train, n_test = tr.count(), te.count()  # materialize cache, not timed

    print(f"[phase] fit-start partitions={n_parts} {tag}", flush=True)
    t0 = time.perf_counter()
    model = build_pipeline().fit(tr)
    train_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    pred = model.transform(te).cache()
    pred.count()  # force full evaluation
    classify_s = time.perf_counter() - t0
    print(f"[phase] fit-end partitions={n_parts} {tag}", flush=True)

    acc = MulticlassClassificationEvaluator(metricName="accuracy").evaluate(pred)
    pred.unpersist()
    tr.unpersist()
    te.unpersist()
    return {"partitions": n_parts, "n_train": n_train, "n_test": n_test,
            "train_s": round(train_s, 4), "classify_s": round(classify_s, 4),
            "articles_per_s": round(n_test / classify_s, 1), "accuracy": round(acc, 4)}


def write_csv(path: Path, rows: list):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data/raw/Khaleej")
    ap.add_argument("--partitions", type=int, nargs="+", default=[2, 4, 8, 16])
    ap.add_argument("--warmup", type=int, default=1, help="discarded runs per N")
    ap.add_argument("--repeats", type=int, default=3, help="measured runs per N (use an odd number)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--log-level", default="WARN")
    ap.add_argument("--out", default="results/partitions.csv")
    args = ap.parse_args()
    if args.repeats < 1 or args.warmup < 0:
        sys.exit("--repeats must be >= 1 and --warmup >= 0")
    if args.repeats % 2 == 0:
        print(f"[warn] --repeats {args.repeats} is even: the median is the mean of the middle two",
              flush=True)

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("partition-experiment").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel(args.log_level)
    print(f"[info] master={sc.master} defaultParallelism={sc.defaultParallelism}", flush=True)

    df = load(spark, args.data_dir).cache()
    print(f"[info] articles loaded: {df.count()}", flush=True)  # cache BEFORE randomSplit => stable split
    train, test = df.randomSplit([0.8, 0.2], seed=args.seed)

    summary, raw = [], []
    for n in args.partitions:
        for i in range(args.warmup):
            run_once(train, test, n, f"warmup {i + 1}/{args.warmup}")
        measured = []
        for i in range(args.repeats):
            r = run_once(train, test, n, f"run {i + 1}/{args.repeats}")
            measured.append(r)
            raw.append({"run": i + 1, **r})
        s = summarize(n, measured)
        summary.append(s)
        print(f"[result] N={n} runs={s['n_runs']} train_median={s['train_s_median']}s "
              f"throughput_median={s['articles_per_s_median']}/s", flush=True)

    out = Path(args.out)
    write_csv(out, summary)
    write_csv(out.with_name(out.stem + "_runs.csv"), raw)
    print(f"[done] wrote {out} and {out.stem}_runs.csv", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
