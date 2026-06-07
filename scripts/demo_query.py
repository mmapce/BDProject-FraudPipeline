"""
Interactive demo query tool — shows live pipeline output in the terminal.
Use this during Q&A if the dashboard isn't available, or to complement MongoDB Compass.

Usage:
    python scripts/demo_query.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pymongo
from src.utils.config import MONGO_URI, MONGO_DB, MONGO_SCORED_COLLECTION, MONGO_ALERTS_COLLECTION


def get_db():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    return client[MONGO_DB]


def summary():
    db = get_db()
    total = db[MONGO_SCORED_COLLECTION].count_documents({})
    print(f"\n{'='*60}")
    print(f"  PIPELINE SUMMARY")
    print(f"{'='*60}")
    print(f"  Total scored transactions : {total:,}")

    for level in ["Low", "Medium", "High", "Critical"]:
        count = db[MONGO_SCORED_COLLECTION].count_documents({"priority_level": level})
        pct = (count / total * 100) if total > 0 else 0
        bar = "█" * int(pct / 2)
        print(f"  {level:10s}: {count:6,}  ({pct:5.1f}%)  {bar}")

    alert_count = db[MONGO_ALERTS_COLLECTION].count_documents({})
    print(f"\n  Active alerts (High+Critical): {alert_count:,}")


def show_recent_alerts(n: int = 5):
    db = get_db()
    alerts = list(
        db[MONGO_ALERTS_COLLECTION]
        .find({}, {"_id": 0})
        .sort("created_at", -1)
        .limit(n)
    )
    print(f"\n{'='*60}")
    print(f"  LAST {n} ALERTS")
    print(f"{'='*60}")
    for a in alerts:
        codes = ", ".join(a.get("reason_codes", [])) or "none"
        print(
            f"  [{a.get('priority_level', '?'):8s}]  score={a.get('risk_score', 0):.3f}  "
            f"codes=[{codes}]  id={a.get('transaction_id', '?')[:12]}..."
        )


def show_critical(n: int = 10):
    db = get_db()
    docs = list(
        db[MONGO_ALERTS_COLLECTION]
        .find({"priority_level": "Critical"}, {"_id": 0})
        .sort("risk_score", -1)
        .limit(n)
    )
    print(f"\n{'='*60}")
    print(f"  TOP {n} CRITICAL ALERTS  (sorted by risk score)")
    print(f"{'='*60}")
    for d in docs:
        codes = ", ".join(d.get("reason_codes", [])) or "none"
        print(f"  score={d.get('risk_score', 0):.4f}  codes=[{codes}]")


def menu():
    while True:
        print("\n  [1] Pipeline summary    [2] Recent alerts    [3] Critical alerts    [q] Quit")
        choice = input("  > ").strip().lower()
        if choice == "1":
            summary()
        elif choice == "2":
            show_recent_alerts()
        elif choice == "3":
            show_critical()
        elif choice == "q":
            break
        else:
            print("  Invalid choice.")


if __name__ == "__main__":
    print("Connecting to MongoDB at", MONGO_URI)
    try:
        summary()
        menu()
    except pymongo.errors.ServerSelectionTimeoutError:
        print("ERROR: Cannot connect to MongoDB. Is docker-compose up?")
        sys.exit(1)
