
"""
FinCore 360 - Idempotent Silver Event History Writer

Stores accepted CDC events in Delta Lake.

The event_id is the unique event identifier.
Repeated event IDs are not inserted again.
"""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def write_event_history(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
) -> dict:
    """
    Insert CDC events into Silver event history.

    Behaviour:
    1. Reject NULL event IDs.
    2. Remove duplicate event IDs within the incoming batch.
    3. Create the Delta table if it does not exist.
    4. Otherwise MERGE only previously unseen event IDs.
    """

    if "event_id" not in df.columns:
        raise ValueError(
            "Silver event history requires event_id."
        )

    if df.rdd.isEmpty():
        return {
            "status": "EMPTY",
            "input_events": 0,
            "distinct_events": 0,
        }

    null_event_count = (
        df.filter(F.col("event_id").isNull()).count()
    )

    if null_event_count > 0:
        raise ValueError(
            f"Found {null_event_count} events with NULL event_id."
        )

    input_count = df.count()

    # Keep one row per event ID in this incoming batch.
    batch = df.dropDuplicates(["event_id"])

    distinct_count = batch.count()

    path = str(Path(target_path))

    Path(path).parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    if not DeltaTable.isDeltaTable(spark, path):

        (
            batch.write
            .format("delta")
            .mode("errorifexists")
            .save(path)
        )

        return {
            "status": "INITIALISED",
            "input_events": input_count,
            "distinct_events": distinct_count,
        }

    target = DeltaTable.forPath(
        spark,
        path,
    )

    target_columns = target.toDF().columns
    source_columns = batch.columns

    if set(target_columns) != set(source_columns):
        raise ValueError(
            "Silver event-history schema mismatch. "
            f"Target-only columns: "
            f"{sorted(set(target_columns) - set(source_columns))}. "
            f"Source-only columns: "
            f"{sorted(set(source_columns) - set(target_columns))}."
        )

    (
        target.alias("target")
        .merge(
            batch.alias("source"),
            "target.event_id = source.event_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    return {
        "status": "MERGED",
        "input_events": input_count,
        "distinct_events": distinct_count,
    }
