
import argparse
import random
import time
import math
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel, Transformer
from pyspark.ml.param.shared import HasInputCol, HasOutputCol
from pyspark.ml.util import DefaultParamsReadable, DefaultParamsWritable
from pyspark.ml.linalg import VectorUDT, Vectors, SparseVector
from pyspark.ml.feature import (
    StringIndexer,
    RegexTokenizer,
    CountVectorizer,
    IDF,
    Normalizer,
)
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


class SublinearTF(
    Transformer,
    HasInputCol,
    HasOutputCol,
    DefaultParamsReadable,
    DefaultParamsWritable
):

    def __init__(
        self,
        inputCol="rawFeatures",
        outputCol="sublinearFeatures"
    ):
        super().__init__()

        self._setDefault(
            inputCol=inputCol,
            outputCol=outputCol
        )

        self._set(
            inputCol=inputCol,
            outputCol=outputCol
        )

    def _transform(self, dataset):

        input_col = self.getInputCol()
        output_col = self.getOutputCol()

        def apply_sublinear_tf(vector):

            if vector is None:
                return None

            if isinstance(vector, SparseVector):

                values = [
                    (int(index), 1.0 + math.log(float(value)))
                    for index, value in zip(
                        vector.indices,
                        vector.values
                    )
                    if value > 0
                ]

                return Vectors.sparse(
                    vector.size,
                    values
                )

            values = [
                1.0 + math.log(float(value))
                if value > 0 else 0.0
                for value in vector
            ]

            return Vectors.dense(values)

        transform_udf = F.udf(
            apply_sublinear_tf,
            VectorUDT()
        )

        return dataset.withColumn(
            output_col,
            transform_udf(F.col(input_col))
        )

    def transformSchema(self, schema):

        input_col = self.getInputCol()
        output_col = self.getOutputCol()

        if input_col not in schema.names:
            raise ValueError(
                f"Input column not found: {input_col}"
            )

        if output_col in schema.names:
            raise ValueError(
                f"Output column already exists: {output_col}"
            )

        return schema.add(
            output_col,
            VectorUDT(),
            True
        )


ARABIC_STOP_WORDS = [
    "في", "من", "على", "إلى", "عن", "أن", "إن", "كان", "كانت",
    "هذا", "هذه", "ذلك", "تلك", "هو", "هي", "هم", "هن",
    "ما", "لا", "لم", "لن", "مع", "بين", "بعد", "قبل",
    "كل", "قد", "كما", "لكن", "أو", "ثم", "حتى", "أي",
    "التي", "الذي", "الذين", "اللذين", "اللواتي",
]


def load_articles(
    spark,
    data_dir,
    max_per_class=None,
    data_pct=100.0,
    seed=42,
    cache=False
):
    root = Path(data_dir).resolve()

    if not root.exists():
        raise FileNotFoundError(f"Dataset directory not found: {root}")

    rows = []
    rng = random.Random(seed)

    for category_dir in sorted(root.iterdir()):
        if not category_dir.is_dir():
            continue

        files = sorted(category_dir.rglob("*.txt"))

        if data_pct < 100:
            limit = max(1, round(len(files) * data_pct / 100))
            files = rng.sample(files, min(limit, len(files)))

        if max_per_class is not None:
            files = rng.sample(files, min(max_per_class, len(files)))

        for file_path in files:
            try:
                content = file_path.read_text(
                    encoding="utf-8",
                    errors="replace"
                )

                if content.strip():
                    relative_path = file_path.relative_to(root).as_posix()

                    rows.append((
                        relative_path,
                        category_dir.name,
                        content
                    ))

            except OSError as exc:
                print(f"Skipping {file_path}: {exc}")

    if not rows:
        raise ValueError(f"No articles found in {root}")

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
        Window.partitionBy("label")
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

    train = ranked.filter(
        F.col("row_number") <= F.col("train_limit")
    )

    test = ranked.filter(
        F.col("row_number") > F.col("train_limit")
    )

    columns = ["path", "label", "text"]

    return train.select(*columns), test.select(*columns)


def split_using_test_list(data, test_list):

    test_paths = [
        line.strip().replace("\\", "/")
        for line in Path(test_list).read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]

    if not test_paths:
        raise ValueError("Test list is empty.")

    if len(test_paths) != len(set(test_paths)):
        raise ValueError("Test list contains duplicate paths.")

    test_path_df = data.sparkSession.createDataFrame(
        [(path,) for path in test_paths],
        ["path"]
    )

    matched_count = (
        data.join(
            test_path_df,
            on="path",
            how="inner"
        ).count()
    )

    if matched_count != len(test_paths):
        raise ValueError(
            f"Test list mismatch: {len(test_paths)} paths listed, "
            f"but only {matched_count} found in dataset."
        )

    test = data.join(
        test_path_df,
        on="path",
        how="inner"
    )

    train = data.join(
        test_path_df,
        on="path",
        how="left_anti"
    )

    return train, test


def build_pipeline(max_features=50000, max_iter=300):

    label_indexer = StringIndexer(
        inputCol="label",
        outputCol="indexedLabel",
        stringOrderType="alphabetAsc"
    )

    tokenizer = RegexTokenizer(
        inputCol="text",
        outputCol="words",
        pattern=r"(?U)\b\w\w+\b",
        gaps=False,
        toLowercase=True
    )

    count_vectorizer = CountVectorizer(
        inputCol="words",
        outputCol="rawFeatures",
        vocabSize=max_features
    )

    sublinear_tf = SublinearTF(
        inputCol="rawFeatures",
        outputCol="sublinearFeatures"
    )

    idf = IDF(
        inputCol="sublinearFeatures",
        outputCol="tfidf"
    )

    normalizer = Normalizer(
        inputCol="tfidf",
        outputCol="features",
        p=2.0
    )

    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="indexedLabel",
        maxIter=max_iter,
        regParam=0.006,
        elasticNetParam=0.0,
        standardization=False
    )

    return Pipeline(stages=[
        label_indexer,
        tokenizer,
        count_vectorizer,
        sublinear_tf,
        idf,
        normalizer,
        classifier
    ])


def evaluate_model(predictions, class_labels):

    metrics = {}

    for metric in [
        "accuracy",
        "weightedPrecision",
        "weightedRecall",
        "f1"
    ]:
        evaluator = MulticlassClassificationEvaluator(
            labelCol="indexedLabel",
            predictionCol="prediction",
            metricName=metric
        )

        metrics[metric] = evaluator.evaluate(predictions)

    per_class = []

    for index, category in enumerate(class_labels):

        class_metrics = {}

        for metric in [
            "precisionByLabel",
            "recallByLabel",
            "fMeasureByLabel"
        ]:
            evaluator = MulticlassClassificationEvaluator(
                labelCol="indexedLabel",
                predictionCol="prediction",
                metricName=metric,
                metricLabel=float(index)
            )

            class_metrics[metric] = evaluator.evaluate(predictions)

        support = predictions.filter(
            F.col("indexedLabel") == float(index)
        ).count()

        per_class.append({
            "category": category,
            "precision": class_metrics["precisionByLabel"],
            "recall": class_metrics["recallByLabel"],
            "f1": class_metrics["fMeasureByLabel"],
            "support": support
        })

    metrics["perClass"] = per_class

    metrics["macroF1"] = (
        sum(item["f1"] for item in per_class) / len(per_class)
        if per_class else 0.0
    )

    return metrics


def add_predicted_label(predictions, labels):

    expression = None

    for index, label in enumerate(labels):
        condition = (
            F.when(
                F.col("prediction") == float(index),
                F.lit(label)
            )
            if expression is None
            else expression.when(
                F.col("prediction") == float(index),
                F.lit(label)
            )
        )

        expression = condition

    if expression is None:
        return predictions.withColumn(
            "predictedLabel",
            F.lit("UNKNOWN")
        )

    return predictions.withColumn(
        "predictedLabel",
        expression.otherwise(F.lit("UNKNOWN"))
    )


def print_debug_information(predictions, model):

    label_indexer_model = model.stages[0]
    labels = label_indexer_model.labels

    print("\n========== DEBUG INFORMATION ==========")

    print("\nLabel mapping:")

    for index, label in enumerate(labels):
        print(f"{index} -> {label}")

    predictions = add_predicted_label(
        predictions,
        labels
    )

    print("\nPrediction distribution:")

    predictions.groupBy(
        "predictedLabel"
    ).count().orderBy(
        "predictedLabel"
    ).show(20, truncate=False)

    print("\nActual vs Predicted:")

    predictions.groupBy(
        "label",
        "predictedLabel"
    ).count().orderBy(
        "label",
        "predictedLabel"
    ).show(100, truncate=False)

    return predictions


def main():

    parser = argparse.ArgumentParser(
        description="SANAD distributed text classification"
    )

    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--test-size", type=float, default=0.2)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-per-class", type=int)
    parser.add_argument("--data-pct", type=float, default=100)
    parser.add_argument("--max-features", type=int, default=50000)
    parser.add_argument("--max-iter", type=int, default=300)
    parser.add_argument("--cache", action="store_true")
    parser.add_argument("--test-list")
    parser.add_argument("--save-model")
    parser.add_argument("--load-model")
    parser.add_argument("--predict-dir")

    args = parser.parse_args()

    if not 0 < args.test_size < 1:
        parser.error("--test-size must be between 0 and 1")

    if args.max_per_class is not None and args.max_per_class < 1:
        parser.error("--max-per-class must be positive")

    if not 0 < args.data_pct <= 100:
        parser.error("--data-pct must be between 0 and 100")

    if args.max_features < 1 or args.max_iter < 1:
        parser.error("Feature count and iterations must be positive")

    if args.test_list and (
        args.max_per_class is not None or args.data_pct < 100
    ):
        parser.error(
            "--test-list cannot be combined with dataset sampling options"
        )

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
            spark,
            args.data_dir,
            args.max_per_class,
            args.data_pct,
            args.seed,
            args.cache
        )

        load_time = time.time() - start_load

        print(f"Total articles: {total}")
        print(f"Data loading time: {load_time:.2f} seconds")

        if args.load_model:
            model = PipelineModel.load(args.load_model)
            print(f"Loaded model from: {args.load_model}")

        else:
            if args.test_list:
                train_data, test_data = split_using_test_list(
                    data,
                    args.test_list
                )
            else:
                train_data, test_data = stratified_split(
                    data,
                    args.test_size,
                    args.seed
                )

            train_count = train_data.count()
            test_count = test_data.count()

            print(f"Training articles: {train_count}")
            print(f"Testing articles: {test_count}")

            pipeline = build_pipeline(
                args.max_features,
                args.max_iter
            )

            print("\nTraining Spark ML pipeline...")

            start_train = time.time()
            model = pipeline.fit(train_data)
            training_time = time.time() - start_train

            print(f"Training time: {training_time:.2f} seconds")

            if args.save_model:
                model.write().overwrite().save(args.save_model)
                print(f"Model saved to: {args.save_model}")

            start_classification = time.time()

            predictions = model.transform(test_data)

            if args.cache:
                predictions = predictions.cache()

            prediction_count = predictions.count()

            predictions = print_debug_information(
                predictions,
                model
            )

            print("\n========== PREDICTION RECORDS ==========")

            for row in predictions.select(
                "path",
                "label",
                "predictedLabel"
            ).orderBy("path").collect():
                print(
                    f"PREDICTION\t{row['path']}\t"
                    f"{row['label']}\t{row['predictedLabel']}"
                )

            class_labels = model.stages[0].labels

            metrics = evaluate_model(
                predictions,
                class_labels
            )

            classification_time = time.time() - start_classification

            print("\n========== RESULTS ==========")
            print(f"Predictions evaluated: {prediction_count}")
            print(f"Accuracy: {metrics['accuracy']:.4f}")
            print(
                f"Weighted Precision: "
                f"{metrics['weightedPrecision']:.4f}"
            )
            print(
                f"Weighted Recall: "
                f"{metrics['weightedRecall']:.4f}"
            )
            print(f"Weighted F1: {metrics['f1']:.4f}")
            print(f"Macro-F1: {metrics['macroF1']:.4f}")

            print("\nPer-class metrics:")
            print(
                f"{'Category':<15} {'Precision':>10} "
                f"{'Recall':>10} {'F1':>10} {'Support':>10}"
            )

            for item in metrics["perClass"]:
                print(
                    f"{item['category']:<15} "
                    f"{item['precision']:>10.4f} "
                    f"{item['recall']:>10.4f} "
                    f"{item['f1']:>10.4f} "
                    f"{item['support']:>10}"
                )

            throughput = (
                prediction_count / classification_time
                if classification_time > 0 else 0
            )

            print("\n========== PERFORMANCE ==========")
            print(f"Data loading time: {load_time:.2f} seconds")
            print(f"Training time: {training_time:.2f} seconds")
            print(
                f"Classification time: {classification_time:.2f} seconds"
            )
            print(f"Throughput: {throughput:.2f} articles/second")

            predictions.select(
                "label",
                "indexedLabel",
                "prediction",
                "predictedLabel"
            ).show(10, truncate=False)

        if args.predict_dir:
            predict_root = Path(args.predict_dir).resolve()

            rows = []

            for file_path in sorted(predict_root.glob("*.txt")):
                text = file_path.read_text(
                    encoding="utf-8",
                    errors="replace"
                )

                if text.strip():
                    rows.append((str(file_path), text))

            if rows:
                new_articles = spark.createDataFrame(
                    rows,
                    ["path", "text"]
                )

                new_predictions = model.transform(new_articles)

                print("\n========== NEW ARTICLE PREDICTIONS ==========")

                new_predictions.select(
                    "path",
                    "prediction"
                ).show(truncate=False)

            else:
                print("No new .txt articles found.")

        print("\nPipeline completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
