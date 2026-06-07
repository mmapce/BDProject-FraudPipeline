"""
Risk score computation and priority assignment.

Implements the locked formula from proposal Equation 1:
    P_score = 0.6 * p_fraud + 0.2 * amount_normalized + 0.2 * velocity_normalized

MinMax normalization is computed per micro-batch using Spark window aggregations
(no Python UDFs — keeps everything serializable and runs on the executor).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.config import (
    ALPHA, BETA, GAMMA,
    THRESHOLD_MEDIUM, THRESHOLD_HIGH, THRESHOLD_CRITICAL,
)


def normalize_within_batch(df: DataFrame, col_name: str, out_col: str) -> DataFrame:
    """
    MinMax-normalize `col_name` across all rows in the current micro-batch.
    Result is clipped to [0, 1] using greatest/least to handle edge cases
    where min == max (all values identical → output 0.0).
    """
    stats = df.agg(
        F.min(col_name).alias("col_min"),
        F.max(col_name).alias("col_max"),
    ).collect()[0]

    col_min = stats["col_min"] or 0.0
    col_max = stats["col_max"] or 1.0
    col_range = col_max - col_min if col_max != col_min else 1.0

    df = df.withColumn(
        out_col,
        F.greatest(
            F.lit(0.0),
            F.least(
                F.lit(1.0),
                (F.col(col_name) - F.lit(col_min)) / F.lit(col_range),
            ),
        ),
    )
    return df


def compute_risk_score(df: DataFrame) -> DataFrame:
    """
    Add `risk_score` column using the locked formula:
        P_score = ALPHA * fraud_probability + BETA * amount_normalized + GAMMA * velocity_normalized

    Assumes columns `fraud_probability`, `amount_normalized`, `velocity_normalized` already exist.
    """
    df = df.withColumn(
        "risk_score",
        F.lit(ALPHA) * F.col("fraud_probability")
        + F.lit(BETA) * F.col("amount_normalized")
        + F.lit(GAMMA) * F.col("velocity_normalized"),
    )
    return df


def assign_priority(df: DataFrame) -> DataFrame:
    """
    Map risk_score to priority level string.
    Thresholds are locked by proposal Table V.
    """
    df = df.withColumn(
        "priority_level",
        F.when(F.col("risk_score") >= THRESHOLD_CRITICAL, "Critical")
         .when(F.col("risk_score") >= THRESHOLD_HIGH, "High")
         .when(F.col("risk_score") >= THRESHOLD_MEDIUM, "Medium")
         .otherwise("Low"),
    )
    return df


def apply_scoring_pipeline(df: DataFrame) -> DataFrame:
    """
    Run the complete scoring pipeline on a DataFrame that has:
    - fraud_probability  (from GBT model)
    - amount             (raw EUR amount)
    - window_tx_count    (rolling count from 5-min tumbling window)

    Returns DataFrame with additional columns:
    amount_normalized, velocity_normalized, risk_score, priority_level
    """
    df = normalize_within_batch(df, "amount", "amount_normalized")
    df = normalize_within_batch(df, "window_tx_count", "velocity_normalized")
    df = compute_risk_score(df)
    df = assign_priority(df)
    return df
