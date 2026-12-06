
"""
SANAD Arabic News Classification
Spark ML Pipeline
"""

from pyspark.sql import SparkSession
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (
    Tokenizer,
    StopWordsRemover,
    HashingTF,
    IDF
)
from pyspark.ml.classification import LogisticRegression


# Arabic stopwords
ARABIC_STOPWORDS = [
    "في", "من", "على", "إلى", "عن",
    "هذا", "هذه", "الذي", "التي",
    "هو", "هي", "كان", "كانت",
    "مع", "ما", "لا", "لم", "لن"
]


def build_pipeline():

    tokenizer = Tokenizer(
        inputCol="text",
        outputCol="words"
    )

    remover = StopWordsRemover(
        inputCol="words",
        outputCol="filtered_words",
        stopWords=ARABIC_STOPWORDS
    )

    hashing_tf = HashingTF(
        inputCol="filtered_words",
        outputCol="raw_features",
        numFeatures=1 << 16
    )

    idf = IDF(
        inputCol="raw_features",
        outputCol="features"
    )

    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=20
    )

    pipeline = Pipeline(stages=[
        tokenizer,
        remover,
        hashing_tf,
        idf,
        classifier
    ])

    return pipeline


def train_model(spark, data_path, model_path):

    # Read labeled training data
    data = spark.read.csv(
        data_path,
        header=True,
        inferSchema=True
    )

    # Build and train pipeline
    pipeline = build_pipeline()
    model = pipeline.fit(data)

    # Save trained model
    model.write().overwrite().save(model_path)

    return model


def classify_folder(spark, model_path, input_path):

    # Load trained pipeline model
    model = PipelineModel.load(model_path)

    # Read new articles
    articles = spark.read.csv(
        input_path,
        header=True,
        inferSchema=True
    )

    # Predict article categories
    predictions = model.transform(articles)

    return predictions


def main():

    spark = (
        SparkSession.builder
        .appName("SANAD-News-Classification")
        .getOrCreate()
    )

    # TODO: Connect actual dataset paths and column names.
    # TODO: Split data into training and testing sets.
    # TODO: Train model and evaluate accuracy.
    # TODO: Classify new articles.

    spark.stop()


if __name__ == "__main__":
    main()
