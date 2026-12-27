
"""
FinCore 360 - Standard Silver Schema Builder

One naming convention is used throughout the Silver pipeline.

Business columns come from PostgreSQL metadata.
CDC columns describe the source change event.
Internal columns support ordering, deletion and lineage.
"""

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


CDC_METADATA_FIELDS = [
    StructField("event_id", StringType(), True),
    StructField("operation", StringType(), True),

    StructField("source_db", StringType(), True),
    StructField("source_schema", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("source_lsn", LongType(), True),
    StructField("source_timestamp_ms", LongType(), True),

    StructField("debezium_timestamp_ms", LongType(), True),
    StructField("is_snapshot", BooleanType(), True),

    StructField("kafka_topic", StringType(), True),
    StructField("kafka_partition", IntegerType(), True),
    StructField("kafka_offset", LongType(), True),

    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("_bronze_source_file", StringType(), True),

    StructField("_is_deleted", BooleanType(), True),
    StructField("_delete_event_id", StringType(), True),
    StructField("_delete_timestamp", TimestampType(), True),

    StructField("_last_source_lsn", LongType(), True),
    StructField("_last_source_timestamp_ms", LongType(), True),
    StructField("_last_kafka_partition", LongType(), True),
    StructField("_last_kafka_offset", LongType(), True),
    StructField("_last_event_id", StringType(), True),
]


def build_silver_schema(source_metadata: dict) -> StructType:
    """
    Combine discovered PostgreSQL business fields with
    standard CDC and internal metadata fields.
    """

    business_fields = list(
        source_metadata["spark_schema"].fields
    )

    business_names = {
        field.name for field in business_fields
    }

    metadata_names = {
        field.name for field in CDC_METADATA_FIELDS
    }

    collisions = business_names.intersection(metadata_names)

    if collisions:
        raise ValueError(
            "Business columns conflict with reserved CDC fields: "
            f"{sorted(collisions)}"
        )

    return StructType(
        business_fields + CDC_METADATA_FIELDS
    )


def get_primary_key(source_metadata: dict) -> list:
    """Return the discovered PostgreSQL primary key."""

    primary_key = source_metadata.get("primary_key", [])

    if not primary_key:
        raise ValueError(
            f"No primary key found for "
            f"{source_metadata.get('schema')}."
            f"{source_metadata.get('table')}"
        )

    return primary_key
