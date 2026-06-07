"""
Reset the pipeline to a clean state.
- Drops all MongoDB collections
- Deletes Spark checkpoints

Cross-platform: works on both macOS and Windows.

Usage:
    python scripts/reset.py
"""

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pymongo
from src.utils.config import (
    MONGO_URI, MONGO_DB,
    MONGO_RAW_COLLECTION, MONGO_SCORED_COLLECTION, MONGO_ALERTS_COLLECTION,
    SPARK_CHECKPOINT_DIR,
)


def reset_mongodb():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]
    for col in [MONGO_RAW_COLLECTION, MONGO_SCORED_COLLECTION, MONGO_ALERTS_COLLECTION]:
        db[col].drop()
        print(f"  Dropped collection: {col}")
    client.close()


def reset_checkpoints():
    cp = Path(SPARK_CHECKPOINT_DIR)
    if cp.exists():
        shutil.rmtree(cp)
        print(f"  Deleted checkpoints: {cp}")
    else:
        print(f"  No checkpoints to delete at {cp}")


if __name__ == "__main__":
    print("Resetting pipeline state...")
    try:
        reset_mongodb()
    except pymongo.errors.ServerSelectionTimeoutError:
        print("WARNING: Cannot connect to MongoDB — skipping collection reset.")

    reset_checkpoints()
    print("Reset complete. Run 'docker-compose up -d' then start producer and consumer.")
