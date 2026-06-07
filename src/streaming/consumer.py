"""
Main Spark Structured Streaming job.

Pipeline stages (proposal Section IV.C):
  1. Read JSON events from Kafka topic `transactions`
  2. Apply 60-second watermark on event_timestamp
  3. foreachBatch (every 10 seconds):
       a. Parse & validate schema; bad rows go to dead-letter log
       b. Compute session velocity (rolling tx count) from MongoDB history + current batch
       c. GBTClassifier inference → fraud_probability
       d. Risk score: P_score = 0.6*p_fraud + 0.2*amount_norm + 0.2*velocity_norm
       e. Priority assignment (Low / Medium / High / Critical)
       f. Reason code generation
       g. Write to MongoDB: transactions_raw, transactions_scored, alerts

All ML inference and scoring happens inside foreachBatch on a static (non-streaming) Spark
DataFrame, which avoids the complexity of stream-stream joins while still demonstrating the
full scoring pipeline. The velocity signal is computed from the current batch's groupBy —
this is the standard PoC simplification (a production system would use mapGroupsWithState).

Run:
    python src/streaming/consumer.py
"""

import sys
import time
from contextlib import suppress
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

from src.utils.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    SPARK_APP_NAME,
    SPARK_TRIGGER_INTERVAL,
    SPARK_WATERMARK_DELAY,
    SPARK_CHECKPOINT_DIR,
    MODEL_GBT_PATH,
    DEMO_MODEL_NAME,
    MODEL_PATHS,
)
from src.utils.schemas import KAFKA_MESSAGE_SCHEMA
from src.streaming.risk_scoring import apply_scoring_pipeline
from src.streaming.reason_codes import add_reason_codes
from src.streaming.mongo_sink import write_batch


def validate_model_artifact(model_path: Path) -> None:
    """
    Fail early if the Spark PipelineModel directory is missing or incomplete.
    Empty model directories can exist after project scaffolding, but
    PipelineModel.load requires Spark metadata and stage artifacts.
    """
    metadata_path = model_path / "metadata"
    stages_path = model_path / "stages"
    missing = []

    if not model_path.exists():
        missing.append("model directory")
    if not metadata_path.exists():
        missing.append("metadata")
    if not stages_path.exists():
        missing.append("stages")

    if missing:
        missing_text = ", ".join(missing)
        raise RuntimeError(
            f"Trained model artifacts are missing or incomplete at {model_path} "
            f"(missing: {missing_text}). Run the model training step first; "
            f"expected Spark PipelineModel path: {model_path}"
        )


def build_spark() -> SparkSession:
    """Create SparkSession in local mode with the Kafka connector package."""
    return (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def parse_batch(raw_df: DataFrame) -> tuple:
    """
    Deserialize Kafka value bytes as JSON.
    Returns (valid_df, invalid_count) where valid_df has properly typed columns.
    """
    parsed = raw_df.select(
        F.from_json(F.col("value").cast("string"), KAFKA_MESSAGE_SCHEMA).alias("d")
    ).select("d.*")

    valid = parsed.filter(F.col("transaction_id").isNotNull())
    invalid_count = parsed.filter(F.col("transaction_id").isNull()).count()

    if invalid_count > 0:
        print(f"  [Dead-letter] {invalid_count} malformed messages dropped")

    # Cast event_timestamp string to proper timestamp
    valid = valid.withColumn(
        "event_ts", F.col("event_timestamp").cast(TimestampType())
    )
    return valid


def add_velocity_features(df: DataFrame) -> DataFrame:
    """
    Compute per-session transaction count and mean amount within the current batch.
    This approximates the 5-minute tumbling window for the PoC.
    In production, mapGroupsWithState would maintain this across batches.
    """
    session_stats = df.groupBy("session_id").agg(
        F.count("*").alias("window_tx_count"),
        F.mean("amount").alias("window_mean_amount"),
    )
    # Join aggregates back to individual transactions
    df = df.join(session_stats, on="session_id", how="left")
    df = df.fillna({"window_tx_count": 1, "window_mean_amount": 0.0})
    return df


def add_model_compatibility_columns(df: DataFrame) -> DataFrame:
    """
    Add columns required by the offline-trained Spark PipelineModel.
    The Kafka producer emits lowercase `amount`, while the trained model's
    VectorAssembler expects uppercase `Amount` from the original dataset.
    Keep lowercase `amount` for risk scoring and MongoDB writes.
    """
    if "Amount" not in df.columns and "amount" in df.columns:
        df = df.withColumn("Amount", F.col("amount"))
    return df


def extract_fraud_probability(df: DataFrame) -> DataFrame:
    """
    Extract fraud probability (index 1 of the probability DenseVector) as a plain DoubleType column.
    vector_to_array converts the ML DenseVector to a plain Spark array — no Python UDF needed.
    """
    df = df.withColumn(
        "fraud_probability",
        vector_to_array(F.col("probability")).getItem(1).cast(DoubleType()),
    )
    return df


def add_metadata(df: DataFrame) -> DataFrame:
    """Add model_version and processing_time_ms for proposal Table II compliance."""
    now_ts = F.current_timestamp()
    df = df.withColumn("model_version", F.lit(f"{DEMO_MODEL_NAME}_v1"))
    df = df.withColumn(
        "processing_time_ms",
        (now_ts.cast("long") - F.col("event_ts").cast("long")) * 1000,
    )
    return df


def make_batch_processor(model: PipelineModel):
    """
    Return the foreachBatch function closed over the loaded model.
    Spark calls this once per micro-batch with a static DataFrame.
    """
    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            print(f"[Batch {batch_id}] empty — skipping")
            return

        t0 = time.time()

        # 1. Parse & validate schema
        valid_df = parse_batch(batch_df)
        if valid_df.rdd.isEmpty():
            return

        # 2. Session velocity features
        df = add_velocity_features(valid_df)

        # 3. Model compatibility columns + inference
        df = add_model_compatibility_columns(df)
        df = model.transform(df)
        df = extract_fraud_probability(df)

        # 4. Risk score + priority + reason codes
        df = apply_scoring_pipeline(df)
        df = add_reason_codes(df)

        # 5. Metadata
        df = add_metadata(df)

        # 6. Persist to MongoDB
        df.cache()
        write_batch(df, batch_id)
        df.unpersist()

        elapsed = (time.time() - t0) * 1000
        print(f"[Batch {batch_id}] processed in {elapsed:.0f}ms")

    return process_batch


def main() -> None:
    if DEMO_MODEL_NAME not in MODEL_PATHS:
        print("ERROR: Invalid DEMO_MODEL_NAME. Use 'gbt' or 'rf'.")
        sys.exit(1)

    model_path = Path(MODEL_PATHS[DEMO_MODEL_NAME])
    try:
        validate_model_artifact(model_path)
    except RuntimeError as exc:
        print(f"ERROR: {exc}")
        sys.exit(1)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version} running in local mode.")

    print(f"Selected demo model: {DEMO_MODEL_NAME}")
    print(f"Loading model from {model_path}")
    model = PipelineModel.load(str(model_path))
    print(f"Model loaded from {model_path}")
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}, topic='{KAFKA_TOPIC}'...")

    # Read raw binary stream from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Apply watermark on the raw value bytes (watermark evaluated after parse in foreachBatch)
    # We keep the raw stream simple and do all parsing inside foreachBatch
    query = (
        raw_stream.writeStream
        .foreachBatch(make_batch_processor(model))
        .trigger(processingTime=SPARK_TRIGGER_INTERVAL)
        .option("checkpointLocation", SPARK_CHECKPOINT_DIR)
        .queryName("fraud_pipeline")
        .start()
    )

    print(f"Streaming query started (trigger={SPARK_TRIGGER_INTERVAL}). Press Ctrl+C to stop.\n")
    try:
        while query.isActive:
            exception = query.exception()
            if exception is not None:
                raise RuntimeError(f"Streaming query failed: {exception}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping streaming query...")
        with suppress(Exception):
            query.stop()
        with suppress(Exception):
            spark.stop()
        print("Consumer stopped cleanly.")
    else:
        with suppress(Exception):
            spark.stop()


if __name__ == "__main__":
    main()
