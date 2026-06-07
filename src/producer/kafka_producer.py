"""
Kafka producer that simulates a live transaction stream by replaying creditcard.csv.

Usage:
    python src/producer/kafka_producer.py --rate 20
    python src/producer/kafka_producer.py --rate 500   # throughput test
    python src/producer/kafka_producer.py --rate 10 --limit 10   # smoke test
    python src/producer/kafka_producer.py --rate 10 --limit 20 --fraud-only

By default, the dataset loops indefinitely so the demo never runs out of events.
Use --limit for a bounded smoke test.
Each row gets a synthetic session_id, a fresh UUID transaction_id, and the
current UTC timestamp — matching what a real feed would provide.
"""

import argparse
import json
import math
import time
import uuid
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.utils.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    SESSION_COUNT,
    DEFAULT_PRODUCER_RATE,
    DATA_RAW_PATH,
)


def build_producer() -> KafkaProducer:
    """Create and return a KafkaProducer with JSON serialization."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        # Batch settings for throughput; latency is acceptable at 10-sec micro-batch
        linger_ms=50,
        batch_size=16384,
    )


def derive_hour(time_seconds: float) -> int:
    """Convert elapsed-seconds Time feature to hour-of-day (0-23)."""
    return int((time_seconds % 86400) / 3600)


def row_to_message(row: pd.Series, row_index: int) -> dict:
    """Build the JSON message dict from a CSV row."""
    session_id = str(row_index % SESSION_COUNT)
    hour = derive_hour(float(row["Time"]))
    return {
        "transaction_id": str(uuid.uuid4()),
        "event_timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()),
        "session_id": session_id,
        "amount": float(row["Amount"]),
        "hour": hour,
        "Time": float(row["Time"]),
        **{f"V{i}": float(row[f"V{i}"]) for i in range(1, 29)},
    }


def run(rate: int, limit: int | None = None, fraud_only: bool = False) -> None:
    """
    Stream transactions from creditcard.csv to Kafka at `rate` events/second.
    Loops over the dataset indefinitely unless `limit` is provided.
    """
    csv_path = Path(DATA_RAW_PATH)
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Dataset not found at {csv_path}. "
            "Download creditcard.csv from Kaggle and place it in data/raw/"
        )

    print(f"Loading dataset from {csv_path}...")
    df = pd.read_csv(csv_path)
    if fraud_only:
        df = df[df["Class"] == 1].reset_index(drop=True)
        if df.empty:
            raise RuntimeError("Fraud-only mode requested, but no Class == 1 rows were found.")
        print(f"Fraud-only mode enabled. Using {len(df):,} fraud rows.")

    total_rows = len(df)
    limit_text = "unbounded" if limit is None else f"{limit:,} messages"
    print(
        f"Loaded {total_rows:,} rows. Producing {limit_text} at "
        f"{rate} events/sec to topic '{KAFKA_TOPIC}'."
    )

    try:
        producer = build_producer()
    except NoBrokersAvailable:
        print("ERROR: Cannot connect to Kafka. Is docker-compose up?")
        raise

    sleep_interval = 1.0 / rate
    row_index = 0
    sent = 0
    start_time = time.time()

    try:
        while limit is None or sent < limit:
            row = df.iloc[row_index % total_rows]
            message = row_to_message(row, row_index)
            # Partition by session_id so all events for a session go to the same partition
            producer.send(KAFKA_TOPIC, key=message["session_id"], value=message)

            sent += 1
            row_index += 1

            if sent % 500 == 0:
                elapsed = time.time() - start_time
                actual_rate = sent / elapsed
                print(f"  Sent {sent:,} messages | actual rate: {actual_rate:.0f} ev/s")

            time.sleep(sleep_interval)

        if limit is not None:
            print(f"Producer stopped after sending {sent:,} messages.")

    except KeyboardInterrupt:
        print(f"\nStopped. Total sent: {sent:,}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka transaction producer")
    parser.add_argument(
        "--rate",
        type=int,
        default=DEFAULT_PRODUCER_RATE,
        help="Events per second to produce (default: %(default)s)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum number of messages to send before exiting",
    )
    parser.add_argument(
        "--fraud-only",
        action="store_true",
        help="Produce only rows where Class == 1; Class is still not emitted",
    )
    args = parser.parse_args()
    run(args.rate, args.limit, args.fraud_only)
