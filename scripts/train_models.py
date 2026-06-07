"""
Train and save the demo Spark MLlib models.

Run from the repository root in a normal terminal:
    python3 scripts/train_models.py

This script is intentionally procedural and explicit so it is easy to explain
during project Q&A. It does not start Kafka, MongoDB, the streaming consumer, or
the dashboard. It only reads processed parquet data, trains offline models,
evaluates them, saves Spark PipelineModel artifacts, and writes metrics.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

from src.utils.config import (
    DATA_TEST_PATH,
    DATA_TRAIN_PATH,
    MODEL_GBT_PATH,
    MODEL_RF_PATH,
)
from src.utils.schemas import FEATURE_COLUMNS


REQUIRED_COLUMNS = FEATURE_COLUMNS + ["Class", "class_weight"]
METRICS_PATH = Path("data/processed/model_metrics.json")


def build_spark() -> SparkSession:
    """Create a local Spark session for offline model training."""
    return (
        SparkSession.builder
        .appName("BDA5011ModelTraining")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )


def verify_columns(df, required_columns, dataset_name: str) -> None:
    """Fail early if a parquet file is missing columns needed by the model."""
    available = set(df.columns)
    missing = [col for col in required_columns if col not in available]
    if missing:
        raise RuntimeError(
            f"{dataset_name} is missing required columns: {missing}. "
            "Run preprocessing first and verify FEATURE_COLUMNS."
        )


def build_pipelines() -> tuple[Pipeline, Pipeline]:
    """
    Build GBT and RandomForest pipelines using the shared demo feature list.
    FEATURE_COLUMNS intentionally uses V1-V28 plus raw Time and raw Amount so
    training matches streaming inference input.
    """
    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features",
        handleInvalid="skip",
    )

    gbt = GBTClassifier(
        labelCol="Class",
        featuresCol="features",
        weightCol="class_weight",
        maxIter=50,
        maxDepth=5,
        seed=42,
    )

    rf = RandomForestClassifier(
        labelCol="Class",
        featuresCol="features",
        weightCol="class_weight",
        numTrees=100,
        maxDepth=10,
        seed=42,
    )

    return Pipeline(stages=[assembler, gbt]), Pipeline(stages=[assembler, rf])


def evaluate_model(model: PipelineModel, test_df, model_name: str) -> dict:
    """
    Evaluate fraud-class precision, recall, F1, and AUPRC.
    AUPRC is the primary ranking metric for the highly imbalanced dataset.
    """
    predictions = model.transform(test_df)

    auprc_evaluator = BinaryClassificationEvaluator(
        labelCol="Class",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR",
    )
    auprc = auprc_evaluator.evaluate(predictions)

    counts = predictions.groupBy("Class", "prediction").count().collect()
    count_map = {
        (int(row["Class"]), int(row["prediction"])): int(row["count"])
        for row in counts
    }

    tp = count_map.get((1, 1), 0)
    fp = count_map.get((0, 1), 0)
    fn = count_map.get((1, 0), 0)
    tn = count_map.get((0, 0), 0)

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if (precision + recall)
        else 0.0
    )

    return {
        "model": model_name,
        "auprc": round(float(auprc), 6),
        "fraud_precision": round(float(precision), 6),
        "fraud_recall": round(float(recall), 6),
        "fraud_f1": round(float(f1), 6),
        "true_positive": tp,
        "false_positive": fp,
        "false_negative": fn,
        "true_negative": tn,
    }


def save_and_verify(model: PipelineModel, output_path: str) -> None:
    """Save a Spark PipelineModel and immediately verify it can be loaded."""
    path = Path(output_path)
    print(f"Saving model to {path} ...")
    model.write().overwrite().save(str(path))

    print(f"Verifying PipelineModel.load({path}) ...")
    PipelineModel.load(str(path))
    print(f"Verified model artifact: {path}")


def main() -> None:
    print("=== BDA5011 Model Training Checkpoint ===")
    print(f"Feature columns ({len(FEATURE_COLUMNS)}): {FEATURE_COLUMNS}")
    print("Feature strategy: raw Time and raw Amount for demo ML model.")

    train_path = Path(DATA_TRAIN_PATH)
    test_path = Path(DATA_TEST_PATH)
    if not train_path.exists() or not test_path.exists():
        raise RuntimeError(
            f"Processed parquet files are missing: {train_path}, {test_path}. "
            "Run preprocessing first."
        )

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark session OK: {spark.version}")

    try:
        print(f"Reading train data: {train_path}")
        train_df = spark.read.parquet(str(train_path))
        print(f"Reading test data: {test_path}")
        test_df = spark.read.parquet(str(test_path))

        verify_columns(train_df, REQUIRED_COLUMNS, "train.parquet")
        verify_columns(test_df, REQUIRED_COLUMNS, "test.parquet")

        train_count = train_df.count()
        test_count = test_df.count()
        print(f"Train rows: {train_count:,}")
        print(f"Test rows : {test_count:,}")

        gbt_pipeline, rf_pipeline = build_pipelines()

        print("Training GBTClassifier primary model ...")
        gbt_model = gbt_pipeline.fit(train_df)
        print("GBTClassifier training complete.")

        print("Training RandomForest baseline model ...")
        rf_model = rf_pipeline.fit(train_df)
        print("RandomForest training complete.")

        save_and_verify(gbt_model, MODEL_GBT_PATH)
        save_and_verify(rf_model, MODEL_RF_PATH)

        print("Evaluating models on test set ...")
        metrics = {
            "feature_columns": FEATURE_COLUMNS,
            "strategy": "raw Time and raw Amount for demo ML model; normalized amount/velocity used separately for risk score",
            "models": [
                evaluate_model(gbt_model, test_df, "GBTClassifier"),
                evaluate_model(rf_model, test_df, "RandomForestClassifier"),
            ],
        }

        METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
        METRICS_PATH.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        print(f"Saved metrics to {METRICS_PATH}")

        for item in metrics["models"]:
            print(
                f"{item['model']}: AUPRC={item['auprc']}, "
                f"F1={item['fraud_f1']}, Recall={item['fraud_recall']}, "
                f"Precision={item['fraud_precision']}"
            )
    finally:
        spark.stop()
        print("Spark stopped.")


if __name__ == "__main__":
    main()
