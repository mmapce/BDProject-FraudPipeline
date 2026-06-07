"""
MongoDB foreachBatch sink.

Called once per Spark micro-batch. Writes to all three collections:
  1. transactions_raw    — every event (minimal fields)
  2. transactions_scored — every event (full schema, proposal Table II)
  3. alerts              — only High/Critical events (proposal Table III, status=open)

Uses pymongo directly inside foreachBatch; this runs on the Spark driver
(local mode) so there is no serialization issue with the MongoClient.
"""

import time
from datetime import datetime, timezone
from typing import Any

import pymongo
from pyspark.sql import DataFrame

from src.utils.config import (
    MONGO_URI,
    MONGO_DB,
    MONGO_RAW_COLLECTION,
    MONGO_SCORED_COLLECTION,
    MONGO_ALERTS_COLLECTION,
    ALERT_PRIORITY_LEVELS,
)


def safe_float(value: Any, default: float | None = None) -> float | None:
    """Convert Spark/Python numeric values to a plain float for MongoDB."""
    if value is None:
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int = 0) -> int:
    """Convert Spark/Python numeric values to a plain int for MongoDB."""
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def safe_list(value: Any) -> list:
    """Return a plain list for MongoDB array fields."""
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return list(value) if isinstance(value, tuple) else [value]


def _get_client() -> pymongo.MongoClient:
    """Return a MongoClient. Called fresh each batch to avoid stale connections."""
    return pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """
    Spark foreachBatch function — receives one micro-batch as a Pandas-convertible DataFrame.
    Inserts into MongoDB. Skips empty batches silently.
    """
    if batch_df.isEmpty():
        return

    rows = batch_df.collect()
    if not rows:
        return

    client = _get_client()
    db = client[MONGO_DB]
    now = datetime.now(timezone.utc).isoformat()

    raw_docs = []
    scored_docs = []
    alert_docs = []

    for row in rows:
        r = row.asDict()
        raw_amount = r.get("amount")
        if raw_amount is None:
            raw_amount = r.get("Amount")
        amount = safe_float(raw_amount)
        timestamp = r.get("event_timestamp")
        reason_codes = safe_list(r.get("reason_codes"))
        predicted_label = safe_int(r.get("prediction"))
        fraud_probability = safe_float(r.get("fraud_probability"), 0.0)
        priority_score = safe_float(r.get("risk_score"), 0.0)
        priority_level = r.get("priority_level", "Low")
        model_version = r.get("model_version", "unknown")

        # ── transactions_raw ─────────────────────────────────────────────────
        raw_docs.append({
            "transaction_id": r["transaction_id"],
            "timestamp": timestamp,
            "event_timestamp": timestamp,
            "session_id": r.get("session_id"),
            "amount": amount,
            "Time": safe_float(r.get("Time")),
            "hour": safe_int(r.get("hour")),
            "ingested_at": now,
        })

        # ── transactions_scored (proposal Table II) ──────────────────────────
        scored_docs.append({
            "transaction_id": r["transaction_id"],
            "timestamp": timestamp,
            "event_timestamp": timestamp,
            "session_id": r.get("session_id"),
            "amount": amount,
            "predicted_label": predicted_label,
            "fraud_probability": fraud_probability,
            "priority_score": priority_score,
            "priority_level": priority_level,
            "reason_codes": reason_codes,
            "model_version": model_version,
            "scored_at": now,
        })

        # ── alerts (only High / Critical) ────────────────────────────────────
        if priority_level in ALERT_PRIORITY_LEVELS:
            alert_docs.append({
                "transaction_id": r["transaction_id"],
                "timestamp": timestamp,
                "event_timestamp": timestamp,
                "session_id": r.get("session_id"),
                "amount": amount,
                "predicted_label": predicted_label,
                "fraud_probability": fraud_probability,
                "priority_score": priority_score,
                "priority_level": priority_level,
                "reason_codes": reason_codes,
                "model_version": model_version,
                "created_at": now,
                "alert_status": "open",
            })

    # Bulk insert — ignore duplicates from checkpoint replay
    opts = {"ordered": False}
    try:
        if raw_docs:
            db[MONGO_RAW_COLLECTION].insert_many(raw_docs, **opts)
        if scored_docs:
            db[MONGO_SCORED_COLLECTION].insert_many(scored_docs, **opts)
        if alert_docs:
            db[MONGO_ALERTS_COLLECTION].insert_many(alert_docs, **opts)
        print(
            f"[Batch {batch_id}] raw={len(raw_docs)} scored={len(scored_docs)} alerts={len(alert_docs)}"
        )
    except pymongo.errors.BulkWriteError as e:
        # Log but don't crash — duplicate _id errors from checkpoint replay are expected
        write_errors = [err for err in e.details.get("writeErrors", []) if err.get("code") != 11000]
        if write_errors:
            print(f"[Batch {batch_id}] MongoDB write errors: {write_errors}")
    finally:
        client.close()
