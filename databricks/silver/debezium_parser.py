
"""
FinCore 360 - Debezium CDC Parser

Input:
Raw Bronze JSONL records written by the Phase 3 Kafka consumer.

Output:
A standard parsed CDC DataFrame used by the Silver pipeline.

The parser reads the Debezium payload and Kafka metadata
without assuming every optional source field is populated.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _has_field(df: DataFrame, column_name: str) -> bool:
    """Check whether a top-level DataFrame column exists."""
    return column_name in df.columns


def _nested_field_exists(data_type, field_name: str) -> bool:
    """Check whether a StructType contains a named field."""
    return (
        hasattr(data_type, "fields")
        and field_name in [field.name for field in data_type.fields]
    )


def _nested_column(df, parent, child, alias, data_type="string"):
    """Return a nested field or a typed NULL when it is absent."""

    if parent not in df.columns:
        return F.lit(None).cast(data_type).alias(alias)

    parent_type = df.schema[parent].dataType

    if not _nested_field_exists(parent_type, child):
        return F.lit(None).cast(data_type).alias(alias)

    return F.col(f"{parent}.`{child}`").cast(data_type).alias(alias)


def parse_debezium_events(bronze_df: DataFrame) -> DataFrame:
    """
    Parse Bronze wrappers into a consistent CDC event structure.

    Required Bronze fields:
        bronze_metadata
        ingestion_timestamp_utc
        debezium_payload

    Expected Debezium payload fields:
        before
        after
        op
        source
        ts_ms
    """

    required = [
        "bronze_metadata",
        "ingestion_timestamp_utc",
        "debezium_payload",
    ]

    missing = [
        name for name in required
        if name not in bronze_df.columns
    ]

    if missing:
        raise ValueError(
            f"Bronze DataFrame is missing required columns: {missing}"
        )

    payload_type = bronze_df.schema["debezium_payload"].dataType

    if not _nested_field_exists(payload_type, "payload"):
        raise ValueError(
            "debezium_payload does not contain a payload field. "
            "Check the Phase 3 Bronze JSON structure."
        )

    df = bronze_df.withColumn(
        "_event",
        F.col("debezium_payload.payload"),
    )

    event_type = df.schema["_event"].dataType

    if not _nested_field_exists(event_type, "op"):
        raise ValueError(
            "Debezium payload is missing its operation field 'op'."
        )

    if not _nested_field_exists(event_type, "source"):
        raise ValueError(
            "Debezium payload is missing its source metadata."
        )

    # Kafka metadata is stored in the Bronze wrapper.
    metadata_type = df.schema["bronze_metadata"].dataType

    def metadata_column(name, alias, data_type="string"):
        if _nested_field_exists(metadata_type, name):
            return F.col(
                f"bronze_metadata.`{name}`"
            ).cast(data_type).alias(alias)

        return F.lit(None).cast(data_type).alias(alias)

    # Source metadata is nested inside the Debezium payload.
    source_type = event_type["source"].dataType

    def source_column(name, alias, data_type="string"):
        if _nested_field_exists(source_type, name):
            return F.col(
                f"_event.source.`{name}`"
            ).cast(data_type).alias(alias)

        return F.lit(None).cast(data_type).alias(alias)

    # Some Bronze writers store the Kafka coordinates in
    # bronze_metadata; others may store them at the top level.
    def kafka_value(name, data_type):
        if _nested_field_exists(metadata_type, name):
            return F.col(
                f"bronze_metadata.`{name}`"
            ).cast(data_type)

        if name in df.columns:
            return F.col(name).cast(data_type)

        return F.lit(None).cast(data_type)

    kafka_topic = kafka_value("kafka_topic", "string")
    kafka_partition = kafka_value("kafka_partition", "int")
    kafka_offset = kafka_value("kafka_offset", "long")

    # Prefer a supplied stable event ID. Otherwise derive a
    # deterministic identifier from Kafka coordinates.
    supplied_event_id = metadata_column(
        "event_id",
        "_supplied_event_id",
        "string",
    )

    event_id = F.coalesce(
        supplied_event_id,
        F.concat_ws(
            ":",
            kafka_topic,
            kafka_partition.cast("string"),
            kafka_offset.cast("string"),
        ),
    )

    snapshot_value = source_column(
        "snapshot",
        "_snapshot_raw",
        "string",
    )

    is_snapshot = F.lower(
        F.trim(snapshot_value)
    ).isin("true", "t", "1", "yes", "last", "incremental")

    result = df.select(
        event_id.alias("event_id"),
        F.col("_event.op").cast("string").alias("operation"),

        F.col("_event.before").alias("before"),
        F.col("_event.after").alias("after"),

        source_column("db", "source_db"),
        source_column("schema", "source_schema"),
        source_column("table", "source_table"),
        source_column("lsn", "source_lsn", "long"),
        source_column("ts_ms", "source_timestamp_ms", "long"),

        F.col("_event.ts_ms").cast("long").alias(
            "debezium_timestamp_ms"
        ),

        is_snapshot.alias("is_snapshot"),

        kafka_topic.alias("kafka_topic"),
        kafka_partition.alias("kafka_partition"),
        kafka_offset.alias("kafka_offset"),

        F.to_timestamp(
            F.col("ingestion_timestamp_utc")
        ).alias("ingestion_timestamp"),

        F.col("_bronze_source_file")
        if "_bronze_source_file" in df.columns
        else F.lit(None).cast("string").alias("_bronze_source_file"),
    )

    return result


def split_cdc_operations(parsed_df: DataFrame) -> dict:
    """
    Split CDC events into snapshot, insert, update, delete
    and unknown operations.
    """

    return {
        "snapshot": parsed_df.filter(
            F.col("operation") == "r"
        ),
        "insert": parsed_df.filter(
            F.col("operation") == "c"
        ),
        "update": parsed_df.filter(
            F.col("operation") == "u"
        ),
        "delete": parsed_df.filter(
            F.col("operation") == "d"
        ),
        "unknown": parsed_df.filter(
            ~F.col("operation").isin("r", "c", "u", "d")
            | F.col("operation").isNull()
        ),
    }
