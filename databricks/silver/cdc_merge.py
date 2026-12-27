
"""
FinCore 360
Phase 4 - Delta Lake CDC MERGE Engine

Maintains the latest state of business records in Delta Lake.

Features:
1. One current-state row per business primary key.
2. Insert and update support.
3. Logical deletion using tombstones.
4. Protection against older events overwriting newer events.
5. Preservation of existing business columns on DELETE.
6. Reprocessing-safe event ordering.

This implementation is designed for the PostgreSQL Debezium
CDC events used in the FinCore 360 local project.
"""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from databricks.silver.cdc_ordering import (
    remove_duplicate_events,
    select_latest_business_events,
)
from databricks.silver.cdc_tombstone import (
    add_tombstone_metadata,
)


ORDER_COLUMNS = [
    "_last_source_lsn",
    "_last_source_timestamp_ms",
    "_last_kafka_partition",
    "_last_kafka_offset",
    "_last_event_id",
]


def _validate_merge_input(
    df: DataFrame,
    primary_key: list,
) -> None:
    """Validate the columns required by the merge engine."""

    if not primary_key:
        raise ValueError("Primary key cannot be empty.")

    required = primary_key + [
        "event_id",
        "operation",
        "source_lsn",
        "source_timestamp_ms",
        "kafka_partition",
        "kafka_offset",
        "ingestion_timestamp",
    ]

    missing = [
        column for column in required
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"CDC merge input is missing columns: {missing}"
        )


def _add_merge_ordering_metadata(
    df: DataFrame,
) -> DataFrame:
    """
    Store ordering information in the target Delta table.

    Events with a source LSN take precedence over snapshot
    events without an LSN.

    Within the same LSN, source timestamp and Kafka position
    provide additional ordering information.
    """

    return (
        df
        .withColumn(
            "_last_source_lsn",
            F.col("source_lsn").cast("long"),
        )
        .withColumn(
            "_last_source_timestamp_ms",
            F.col("source_timestamp_ms").cast("long"),
        )
        .withColumn(
            "_last_kafka_partition",
            F.col("kafka_partition").cast("long"),
        )
        .withColumn(
            "_last_kafka_offset",
            F.col("kafka_offset").cast("long"),
        )
        .withColumn(
            "_last_event_id",
            F.col("event_id").cast("string"),
        )
    )


def _is_newer_event():
    """
    Return a Spark SQL expression comparing source and target.

    Ordering:
    1. Events with a non-null LSN outrank events without one.
    2. Higher LSN wins.
    3. Higher source timestamp wins.
    4. Higher Kafka partition is a deterministic tie-breaker.
    5. Higher Kafka offset wins within the partition.
    6. Event ID is the final deterministic tie-breaker.

    Kafka partition is not a globally chronological value.
    It is used here only as a deterministic tie-breaker.
    """

    source_has_lsn = (
        F.col("source._last_source_lsn").isNotNull()
    )

    target_has_lsn = (
        F.col("target._last_source_lsn").isNotNull()
    )

    source_lsn = F.coalesce(
        F.col("source._last_source_lsn"),
        F.lit(-1),
    )

    target_lsn = F.coalesce(
        F.col("target._last_source_lsn"),
        F.lit(-1),
    )

    source_ts = F.coalesce(
        F.col("source._last_source_timestamp_ms"),
        F.lit(-1),
    )

    target_ts = F.coalesce(
        F.col("target._last_source_timestamp_ms"),
        F.lit(-1),
    )

    source_partition = F.coalesce(
        F.col("source._last_kafka_partition"),
        F.lit(-1),
    )

    target_partition = F.coalesce(
        F.col("target._last_kafka_partition"),
        F.lit(-1),
    )

    source_offset = F.coalesce(
        F.col("source._last_kafka_offset"),
        F.lit(-1),
    )

    target_offset = F.coalesce(
        F.col("target._last_kafka_offset"),
        F.lit(-1),
    )

    source_event_id = F.coalesce(
        F.col("source._last_event_id"),
        F.lit(""),
    )

    target_event_id = F.coalesce(
        F.col("target._last_event_id"),
        F.lit(""),
    )

    return (
        (source_has_lsn & ~target_has_lsn)
        |
        (
            (source_has_lsn == target_has_lsn)
            & (
                (source_lsn > target_lsn)
                |
                (
                    (source_lsn == target_lsn)
                    & (
                        (source_ts > target_ts)
                        |
                        (
                            (source_ts == target_ts)
                            & (
                                (source_partition > target_partition)
                                |
                                (
                                    (source_partition == target_partition)
                                    & (
                                        (source_offset > target_offset)
                                        |
                                        (
                                            (source_offset == target_offset)
                                            & (
                                                source_event_id
                                                > target_event_id
                                            )
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
            )
        )
    )


def _build_merge_condition(
    primary_key: list,
) -> str:
    """Build the Delta MERGE primary-key matching condition."""

    return " AND ".join(
        [
            f"target.`{column}` = source.`{column}`"
            for column in primary_key
        ]
    )


def _build_update_expressions(
    source_columns: list,
    primary_key: list,
) -> dict:
    """
    Build update expressions for normal insert/update events.

    Business columns and CDC metadata are updated together.
    Primary-key values are not modified.
    """

    return {
        column: F.col(f"source.`{column}`")
        for column in source_columns
        if column not in primary_key
    }


def prepare_cdc_batch(
    df: DataFrame,
    primary_key: list,
) -> DataFrame:
    """
    Prepare one latest event per business primary key.

    Duplicate event IDs are removed before selecting the
    latest event for each primary key.
    """

    _validate_merge_input(df, primary_key)

    deduplicated_df = remove_duplicate_events(df)

    latest_df = select_latest_business_events(
        deduplicated_df,
        primary_key,
    )

    latest_df = add_tombstone_metadata(latest_df)

    return _add_merge_ordering_metadata(latest_df)


def merge_cdc_into_silver(
    spark: SparkSession,
    df: DataFrame,
    silver_path: str,
    primary_key: list,
) -> dict:
    """
    Merge the latest CDC events into a current-state Delta table.

    Behaviour:

    Existing record + newer INSERT/UPDATE/SNAPSHOT:
        Update business values and CDC metadata.

    Existing record + newer DELETE:
        Preserve business values and update deletion metadata.

    Missing record + INSERT/UPDATE/SNAPSHOT:
        Insert the business record.

    Missing record + DELETE:
        Do not insert an incomplete tombstone.

    Older or duplicate events:
        Ignore them.

    Returns a processing summary.
    """

    if df.rdd.isEmpty():
        return {
            "status": "EMPTY",
            "records_received": 0,
            "records_prepared": 0,
            "records_upserts": 0,
            "records_deletes": 0,
        }

    prepared_df = prepare_cdc_batch(
        df,
        primary_key,
    )

    upserts_df = prepared_df.filter(
        F.col("operation").isin("c", "u", "r")
    )

    deletes_df = prepared_df.filter(
        F.col("operation") == "d"
    )

    unknown_df = prepared_df.filter(
        ~F.col("operation").isin("c", "u", "r", "d")
    )

    if not unknown_df.rdd.isEmpty():
        raise ValueError(
            "CDC batch contains unsupported operations."
        )

    received_count = df.count()
    prepared_count = prepared_df.count()
    upsert_count = upserts_df.count()
    delete_count = deletes_df.count()

    target_path = str(Path(silver_path))

    # No Delta table exists yet.
    if not DeltaTable.isDeltaTable(spark, target_path):

        if upsert_count == 0:
            return {
                "status": "NO_INITIAL_UPSERTS",
                "records_received": received_count,
                "records_prepared": prepared_count,
                "records_upserts": 0,
                "records_deletes": delete_count,
            }

        (
            upserts_df
            .write
            .format("delta")
            .mode("overwrite")
            .save(target_path)
        )

        return {
            "status": "INITIALISED",
            "records_received": received_count,
            "records_prepared": prepared_count,
            "records_upserts": upsert_count,
            "records_deletes": delete_count,
        }

    # Existing Delta current-state table.
    delta_table = DeltaTable.forPath(
        spark,
        target_path,
    )

    target_columns = delta_table.toDF().columns

    source_columns = prepared_df.columns

    missing_target_columns = [
        column
        for column in source_columns
        if column not in target_columns
    ]

    if missing_target_columns:
        raise ValueError(
            "Target Delta table does not contain all source "
            f"columns: {missing_target_columns}. "
            "Schema evolution must be handled explicitly."
        )

    missing_order_columns = [
        column
        for column in ORDER_COLUMNS
        if column not in target_columns
    ]

    if missing_order_columns:
        raise ValueError(
            "Target table is missing CDC ordering columns: "
            f"{missing_order_columns}. Rebuild or migrate "
            "the target schema before merging."
        )

    if upsert_count == 0 and delete_count == 0:
        return {
            "status": "NO_VALID_OPERATIONS",
            "records_received": received_count,
            "records_prepared": prepared_count,
            "records_upserts": 0,
            "records_deletes": 0,
        }

    merge_condition = _build_merge_condition(
        primary_key
    )

    newer_condition = _is_newer_event()

    # DELETE updates only CDC metadata.
    # It must not replace existing business values with
    # incomplete Debezium before-image values.
    delete_update_columns = [
        "_is_deleted",
        "_delete_event_id",
        "_delete_timestamp",
        "_last_source_lsn",
        "_last_source_timestamp_ms",
        "_last_kafka_partition",
        "_last_kafka_offset",
        "_last_event_id",
        "event_id",
        "operation",
        "source_lsn",
        "source_timestamp_ms",
        "kafka_partition",
        "kafka_offset",
        "ingestion_timestamp",
    ]

    delete_update = {
        column: F.col(f"source.`{column}`")
        for column in delete_update_columns
        if column in source_columns
        and column in target_columns
    }

    normal_update = _build_update_expressions(
        source_columns,
        primary_key,
    )

    (
        delta_table.alias("target")
        .merge(
            prepared_df.alias("source"),
            merge_condition,
        )
        .whenMatchedUpdate(
            condition=(
                newer_condition
                & (F.col("source.operation") == "d")
            ),
            set=delete_update,
        )
        .whenMatchedUpdate(
            condition=(
                newer_condition
                & F.col("source.operation").isin("c", "u", "r")
            ),
            set=normal_update,
        )
        .whenNotMatchedInsert(
            condition=F.col("source.operation").isin("c", "u", "r"),
            values={
                column: F.col(f"source.`{column}`")
                for column in source_columns
            },
        )
        .execute()
    )

    return {
        "status": "MERGED",
        "records_received": received_count,
        "records_prepared": prepared_count,
        "records_upserts": upsert_count,
        "records_deletes": delete_count,
    }
