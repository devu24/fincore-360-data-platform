
"""
FinCore 360
Phase 4 - CDC Event Ordering

Responsibilities:
1. Remove duplicate CDC event IDs.
2. Validate primary keys.
3. Establish deterministic event ordering.
4. Select the latest event for each business key.

This module does not physically delete records.
Logical deletion handling is implemented separately.
"""

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def validate_primary_key(
    df: DataFrame,
    primary_key: list,
):
    """
    Separate records with valid and invalid primary keys.

    Returns:
        valid_df
        invalid_df

    A primary key is invalid if any key column is NULL
    or an empty string.
    """

    if not primary_key:
        raise ValueError("Primary key definition cannot be empty.")

    missing_columns = [
        column
        for column in primary_key
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Primary-key columns missing from DataFrame: "
            f"{missing_columns}"
        )

    conditions = []

    for column in primary_key:
        condition = F.col(column).isNotNull()

        if isinstance(
            df.schema[column].dataType,
            __import__(
                "pyspark.sql.types",
                fromlist=["StringType"],
            ).StringType,
        ):
            condition = (
                condition
                & (F.trim(F.col(column)) != "")
            )

        conditions.append(condition)

    valid_condition = reduce(
        lambda left, right: left & right,
        conditions,
    )

    valid_df = df.filter(valid_condition)
    invalid_df = df.filter(~valid_condition)

    return valid_df, invalid_df


def remove_duplicate_events(
    df: DataFrame,
) -> DataFrame:
    """
    Remove repeated CDC event IDs.

    If the same event is present more than once,
    retain the copy with the latest ingestion timestamp.

    Event IDs must be stable across reprocessing.
    """

    required_columns = [
        "event_id",
        "ingestion_timestamp",
    ]

    missing = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Required event columns missing: {missing}"
        )

    window = (
        Window
        .partitionBy("event_id")
        .orderBy(
            F.col("ingestion_timestamp").desc_nulls_last(),
            F.col("kafka_partition").desc_nulls_last(),
            F.col("kafka_offset").desc_nulls_last(),
        )
    )

    return (
        df
        .withColumn(
            "_event_duplicate_rank",
            F.row_number().over(window),
        )
        .filter(F.col("_event_duplicate_rank") == 1)
        .drop("_event_duplicate_rank")
    )


def add_cdc_ordering_columns(
    df: DataFrame,
) -> DataFrame:
    """
    Add normalised ordering columns.

    Ordering priority:
    1. PostgreSQL source LSN.
    2. Source timestamp.
    3. Kafka partition.
    4. Kafka offset.
    5. Event ID as deterministic final tie-breaker.

    Kafka preserves offset ordering within a partition.
    Events for the same PostgreSQL key should be routed
    to the same Kafka partition when the key is configured
    correctly.
    """

    required_columns = [
        "source_lsn",
        "source_timestamp_ms",
        "kafka_partition",
        "kafka_offset",
        "event_id",
    ]

    missing = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"CDC ordering columns missing: {missing}"
        )

    return (
        df
        .withColumn(
            "_order_lsn",
            F.col("source_lsn").cast("long"),
        )
        .withColumn(
            "_order_source_timestamp",
            F.col("source_timestamp_ms").cast("long"),
        )
        .withColumn(
            "_order_partition",
            F.col("kafka_partition").cast("long"),
        )
        .withColumn(
            "_order_offset",
            F.col("kafka_offset").cast("long"),
        )
    )


def select_latest_business_events(
    df: DataFrame,
    primary_key: list,
) -> DataFrame:
    """
    Select the newest CDC event for each business primary key.

    Important:
    Delete events are retained in the result. They are not
    filtered out here because downstream processing must
    know that the business record was deleted.

    This function produces one latest event per primary key.
    It does not perform a Delta MERGE.
    """

    valid_df, invalid_df = validate_primary_key(
        df,
        primary_key,
    )

    # Invalid records are deliberately not silently included.
    # The caller must write invalid_df to quarantine separately.
    del invalid_df

    ordered_df = add_cdc_ordering_columns(valid_df)

    ordering_window = (
        Window
        .partitionBy(*primary_key)
        .orderBy(
            F.col("_order_lsn").desc_nulls_last(),
            F.col("_order_source_timestamp").desc_nulls_last(),
            F.col("_order_partition").desc_nulls_last(),
            F.col("_order_offset").desc_nulls_last(),
            F.col("event_id").desc_nulls_last(),
        )
    )

    return (
        ordered_df
        .withColumn(
            "_business_event_rank",
            F.row_number().over(ordering_window),
        )
        .filter(F.col("_business_event_rank") == 1)
        .drop("_business_event_rank")
    )


def prepare_current_state_batch(
    df: DataFrame,
    primary_key: list,
) -> DataFrame:
    """
    Prepare the latest known event per business record.

    The resulting DataFrame contains one event per primary key.
    Delete events are retained for the tombstone stage.
    """

    deduplicated_df = remove_duplicate_events(df)

    latest_df = select_latest_business_events(
        deduplicated_df,
        primary_key,
    )

    return latest_df.drop(
        "_order_lsn",
        "_order_source_timestamp",
        "_order_partition",
        "_order_offset",
    )
