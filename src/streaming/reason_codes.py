"""
Rule-based reason code generation.

Produces an array of string codes per transaction according to proposal Table VI.
All logic uses Spark native expressions (array/when) — no Python UDFs.

Codes:
    HIGH_MODEL_SCORE       — fraud_probability >= 0.70
    HIGH_TRANSACTION_AMOUNT — amount_normalized >= 0.80
    HIGH_WINDOW_ACTIVITY   — velocity_normalized >= 0.75
    UNUSUAL_TIME_PATTERN   — hour in [0, 1, 2, 3, 4, 5]
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.config import (
    REASON_HIGH_MODEL_SCORE_THRESHOLD,
    REASON_HIGH_AMOUNT_THRESHOLD,
    REASON_HIGH_VELOCITY_THRESHOLD,
    REASON_UNUSUAL_HOURS,
)


def add_reason_codes(df: DataFrame) -> DataFrame:
    """
    Append a `reason_codes` column (array<string>) to `df`.

    Each element is included only when its trigger condition is met,
    so a transaction may have 0 to 4 codes.
    """
    # Build each potential code as a conditional string (None when not triggered)
    model_score_code = F.when(
        F.col("fraud_probability") >= REASON_HIGH_MODEL_SCORE_THRESHOLD,
        F.lit("HIGH_MODEL_SCORE"),
    )
    amount_code = F.when(
        F.col("amount_normalized") >= REASON_HIGH_AMOUNT_THRESHOLD,
        F.lit("HIGH_TRANSACTION_AMOUNT"),
    )
    velocity_code = F.when(
        F.col("velocity_normalized") >= REASON_HIGH_VELOCITY_THRESHOLD,
        F.lit("HIGH_WINDOW_ACTIVITY"),
    )
    time_code = F.when(
        F.col("hour").isin(REASON_UNUSUAL_HOURS),
        F.lit("UNUSUAL_TIME_PATTERN"),
    )

    # array_compact removes nulls — result is a clean array of only triggered codes
    df = df.withColumn(
        "reason_codes",
        F.array_compact(F.array(model_score_code, amount_code, velocity_code, time_code)),
    )
    return df
