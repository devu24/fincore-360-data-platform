
"""
FinCore 360 - CDC Deduplication

Removes repeated deliveries of the same Kafka event.

Ordering priority:
1. PostgreSQL source LSN
2. Debezium source timestamp
3. Kafka partition and offset
4. Event ID
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def remove_duplicate_events(
    dataframe: DataFrame
) -> DataFrame:
    """
    Retain one record per unique event_id.

    If duplicate event IDs exist, keep the record with
    the latest ingestion timestamp.
    """

    required_columns = [
        "event_id",
        "ingestion_timestamp_utc"
    ]

    missing = [
        column
        for column in required_columns
        if column not in dataframe.columns
    ]

    if missing:
        raise ValueError(
            f"Missing deduplication columns: {missing}"
        )

    window = (
        Window
        .partitionBy("event_id")
        .orderBy(
            F.col("ingestion_timestamp_utc").desc()
        )
    )

    return (
        dataframe
        .withColumn(
            "_duplicate_rank",
            F.row_number().over(window)
        )
        .filter(
            F.col("_duplicate_rank") == 1
        )
        .drop("_duplicate_rank")
    )


def select_latest_business_events(
    dataframe: DataFrame,
    primary_key: str
) -> DataFrame:
    """
    Select the latest event for each business primary key.

    This function is intended for full current-state
    reconstruction after the event history has been
    ordered.

    It is not a replacement for applying every CDC
    event in sequence when audit history is required.
    """

    if primary_key not in dataframe.columns:
        raise ValueError(
            f"Primary key column not found: {primary_key}"
        )

    ordering_columns = []

    if "source_lsn" in dataframe.columns:
        ordering_columns.append(
            F.col("source_lsn").desc_nulls_last()
        )

    if "source_timestamp_ms" in dataframe.columns:
        ordering_columns.append(
            F.col("source_timestamp_ms").desc_nulls_last()
        )

    if "kafka_partition" in dataframe.columns:
        ordering_columns.append(
            F.col("kafka_partition").desc_nulls_last()
        )

    if "kafka_offset" in dataframe.columns:
        ordering_columns.append(
            F.col("kafka_offset").desc_nulls_last()
        )

    if not ordering_columns:
        ordering_columns.append(
            F.col("event_id").desc()
        )

    window = (
        Window
        .partitionBy(primary_key)
        .orderBy(*ordering_columns)
    )

    return (
        dataframe
        .withColumn(
            "_latest_rank",
            F.row_number().over(window)
        )
        .filter(
            F.col("_latest_rank") == 1
        )
        .drop("_latest_rank")
    )
