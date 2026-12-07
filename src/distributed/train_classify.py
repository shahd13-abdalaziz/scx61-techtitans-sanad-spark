
import argparse
import math
import random
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, Tokenizer, HashingTF, IDF
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


def load_articles(spark, data_dir, max_per_class=None, data_pct=100.0, seed=42, cache=False):
    root = Path(data_dir).resolve()
    rows = []

    if not root.exists():
        raise FileNotFoundError(f"Dataset directory not found: {root}")

    for category_dir in sorted(root.iterdir()):
        if not category_dir.is_dir():
            continue

        files = sorted(category_dir.glob("*.txt"))
        if not files:
            continue

        if data_pct < 100.0:
            rng = random.Random(seed)
            pct_limit = max(1, round(len(files) * (data_pct / 100.0)))
            files = rng.sample(files, min(pct_limit, len(files)))

        if max_per_class is not None:
            rng = random.Random(seed)
            files = rng.sample(files, min(max_per_class, len(files)))

        for file_path in files:
            try:
                content = file_path.read_text(
                    encoding="utf-8",
                    errors="replace"
                )

                if content.strip():
                    rows.append((
                        str(file_path),
                        category_dir.name,
                        content
                    ))

            except OSError as exc:
                print(f"Skipping {file_path}: {exc}")

    if not rows:
        raise ValueError(f"No .txt articles found in: {root}")

    data = spark.createDataFrame(
        rows,
        ["path", "label", "text"]
    )

    if cache:
        data = data.cache()

    total = data.count()

    return data, total


def stratified_split(data, test_size=0.2, seed=42):
    window = (
        Window
        .partitionBy("label")
        .orderBy(F.rand(seed), F.col("path"))
    )

    ranked = data.withColumn(
        "row_number",
        F.row_number().over(window)
    )

    counts = (
        data.groupBy("label")
        .count()
        .withColumnRenamed("count", "class_count")
    )

    ranked = ranked.join(counts, on="label")

    ranked = ranked.withColumn(
        "train_limit",
        F.floor(F.col("class_count") * (1.0 - test_size))
    )

    train = (
        ranked
        .filter(F.col("row_number") <= F.col("train_limit"))
        .drop("row_number", "class_count", "train_limit")
    )

    test = (
        ranked
        .filter(F.col("row_number") > F.col("train_limit"))
        .drop("row_number", "class_count", "train_limit")
    )

    return train, test


def build_pipeline(max_features=50000, max_iter=300):
    label_indexer = StringIndexer(
        inputCol="label",
        outputCol="indexedLabel",
        handleInvalid="error"
    )

    tokenizer = Tokenizer(
        inputCol="text",
        outputCol="words"
    )

    hashing_tf = HashingTF(
        inputCol="words",
        outputCol="rawFeatures",
        numFeatures=max_features
    )

    idf = IDF(
        inputCol="rawFeatures",
        outputCol="features"
    )

    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="indexedLabel",
        maxIter=max_iter
    )

    pipeline = Pipeline(stages=[
        label_indexer,
        tokenizer,
        hashing_tf,
        idf,
        classifier
    ])

    return pipeline


def main():
    parser = argparse.ArgumentParser(
        description="Distributed text classification using Spark ML"
    )

    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--test-size", type=float, default=0.2)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-per-class", type=int, default=None)
    parser.add_argument("--data-pct", type=float, default=100.0)
    parser.add_argument("--max-features", type=int, default=50000)
    parser.add_argument("--max-iter", type=int, default=300)
    parser.add_argument("--cache", action="store_true")

    args = parser.parse_args()

    if not 0 < args.test_size < 1:
        parser.error("--test-size must be between 0 and 1")

    if args.max_per_class is not None and args.max_per_class < 1:
        parser.error("--max-per-class must be positive")

    if not 0 < args.data_pct <= 100:
        parser.error("--data-pct must be between 0 (exclusive) and 100 (inclusive)")

    if args.max_features < 1 or args.max_iter < 1:
        parser.error("--max-features and --max-iter must be positive")

    spark = (
        SparkSession.builder
        .appName("SANAD-Distributed-Text-Classification")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n========== SANAD SPARK PIPELINE ==========\n")

        start_load = time.time()

        data, total = load_articles(
            spark=spark,
            data_dir=args.data_dir,
            max_per_class=args.max_per_class,
            data_pct=args.data_pct,
            seed=args.seed,
            cache=args.cache
        )

        load_time = time.time() - start_load

        categories = sorted(
            row["label"]
            for row in data.select("label").distinct().collect()
        )

        print(f"Total articles: {total}")
        print(f"Categories ({len(categories)}): {categories}")
        print(f"Data loading time: {load_time:.2f} seconds")

        train_data, test_data = stratified_split(
            data,
            test_size=args.test_size,
            seed=args.seed
        )

        train_count = train_data.count()
        test_count = test_data.count()

        print(f"\nTraining articles: {train_count}")
        print(f"Testing articles: {test_count}")

        pipeline = build_pipeline(
            max_features=args.max_features,
            max_iter=args.max_iter
        )

        print("\nTraining Spark ML pipeline...")

        start_train = time.time()

        model = pipeline.fit(train_data)

        training_time = time.time() - start_train

        print(f"Training time: {training_time:.2f} seconds")

        print("\nRunning predictions...")

        predictions = model.transform(test_data)

        if args.cache:
            predictions = predictions.cache()

        prediction_count = predictions.count()

        accuracy_evaluator = MulticlassClassificationEvaluator(
            labelCol="indexedLabel",
            predictionCol="prediction",
            metricName="accuracy"
        )

        precision_evaluator = MulticlassClassificationEvaluator(
            labelCol="indexedLabel",
            predictionCol="prediction",
            metricName="weightedPrecision"
        )

        recall_evaluator = MulticlassClassificationEvaluator(
            labelCol="indexedLabel",
            predictionCol="prediction",
            metricName="weightedRecall"
        )

        f1_evaluator = MulticlassClassificationEvaluator(
            labelCol="indexedLabel",
            predictionCol="prediction",
            metricName="f1"
        )

        accuracy = accuracy_evaluator.evaluate(predictions)
        precision = precision_evaluator.evaluate(predictions)
        recall = recall_evaluator.evaluate(predictions)
        f1 = f1_evaluator.evaluate(predictions)

        print("\n========== RESULTS ==========")
        print(f"Predictions evaluated: {prediction_count}")
        print(f"Accuracy:  {accuracy:.4f}")
        print(f"Precision: {precision:.4f}")
        print(f"Recall:    {recall:.4f}")
        print(f"F1 Score:  {f1:.4f}")

        print("\n========== PERFORMANCE ==========")
        print(f"Data loading time: {load_time:.2f} seconds")
        print(f"Training time: {training_time:.2f} seconds")

        print("\n========== SAMPLE PREDICTIONS ==========")

        predictions.select(
            "label",
            "indexedLabel",
            "prediction"
        ).show(10, truncate=False)

        print("\nPipeline completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
