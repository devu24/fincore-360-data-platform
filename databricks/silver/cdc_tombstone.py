
"""
FinCore 360
Phase 4 - CDC Tombstone Handling

A tombstone is a retained representation of a deleted record.

Instead of physically removing a record from the current-state
Delta table, we mark it as deleted.

This protects the current-state design from accidental record
resurrection during event replay.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_cdc_operation_column(
    df: DataFrame,
) -> None:
    """Check that the CDC operation column exists."""

    if "operation" not in df.columns:
        raise ValueError(
            "CDC DataFrame must contain an 'operation' column."
        )


def normalise_cdc_operation(
    df: DataFrame,
) -> DataFrame:
    """
    Normalise Debezium operation values.

    Expected values:
        c = create
        u = update
        d = delete
        r = snapshot read

    The parser in this project extracts these operation values.
    """

    validate_cdc_operation_column(df)

    return df.withColumn(
        "operation",
        F.lower(F.trim(F.col("operation").cast("string"))),
    )


def add_tombstone_metadata(
    df: DataFrame,
) -> DataFrame:
    """
    Add deletion-state metadata.

    _is_deleted:
        True for DELETE events.
        False for create, update and snapshot events.

    _delete_event_id:
        Identifies the CDC event responsible for deletion.

    _delete_timestamp:
        Ingestion timestamp associated with the delete event.

    This function does not physically delete or overwrite
    business columns.
    """

    df = normalise_cdc_operation(df)

    if "event_id" not in df.columns:
        raise ValueError(
            "CDC DataFrame must contain event_id."
        )

    if "ingestion_timestamp" not in df.columns:
        raise ValueError(
            "CDC DataFrame must contain ingestion_timestamp."
        )

    return (
        df
        .withColumn(
            "_is_deleted",
            F.col("operation") == F.lit("d"),
        )
        .withColumn(
            "_delete_event_id",
            F.when(
                F.col("operation") == "d",
                F.col("event_id"),
            ).otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "_delete_timestamp",
            F.when(
                F.col("operation") == "d",
                F.col("ingestion_timestamp"),
            ).otherwise(
                F.lit(None).cast("timestamp")
            ),
        )
    )


def split_upserts_and_deletes(
    df: DataFrame,
):
    """
    Separate business upserts from delete events.

    Upserts:
        Create, update and snapshot-read events.

    Deletes:
        Delete events only.

    Both DataFrames retain their original business columns
    and CDC metadata.

    Returns:
        upserts_df, deletes_df
    """

    prepared_df = add_tombstone_metadata(df)

    upserts_df = prepared_df.filter(
        F.col("operation").isin("c", "u", "r")
    )

    deletes_df = prepared_df.filter(
        F.col("operation") == "d"
    )

    return upserts_df, deletes_df


def prepare_tombstone_record(
    deletes_df: DataFrame,
    primary_key: list,
) -> DataFrame:
    """
    Prepare the tombstone records for a current-state merge.

    Only primary-key fields and CDC metadata are required
    to identify a deletion.

    Business fields are intentionally retained in the
    DataFrame if present, but the downstream merge must
    not overwrite existing business values on DELETE.

    For a DELETE event with no matching current-state row,
    nullable business fields may remain NULL in a newly
    inserted tombstone record.
    """

    if not primary_key:
        raise ValueError(
            "Primary-key definition cannot be empty."
        )

    required_columns = (
        primary_key
        + [
            "event_id",
            "operation",
            "ingestion_timestamp",
            "_is_deleted",
            "_delete_event_id",
            "_delete_timestamp",
        ]
    )

    missing = [
        column
        for column in required_columns
        if column not in deletes_df.columns
    ]

    if missing:
        raise ValueError(
            f"Required tombstone columns missing: {missing}"
        )

    return deletes_df.filter(
        F.col("_is_deleted") == F.lit(True)
    )
