
"""
FinCore 360 - Bronze Record Schema

Describes the outer structure written by BronzeWriter.

The original Debezium payload is retained as a nested
Spark structure. Its detailed schema is inferred from
each source table's JSON records because Debezium
includes source-specific fields.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    ArrayType
)


def bronze_metadata_schema() -> StructType:
    """
    Schema for the Bronze metadata object.
    """

    header_schema = StructType([
        StructField("name", StringType(), True),
        StructField("value", StringType(), True)
    ])

    key_schema = StructType([
        StructField("schema", StringType(), True),
        StructField("payload", StringType(), True)
    ])

    return StructType([
        StructField("event_id", StringType(), False),
        StructField("source_system", StringType(), True),
        StructField("kafka_topic", StringType(), False),
        StructField("kafka_partition", IntegerType(), False),
        StructField("kafka_offset", LongType(), False),
        StructField("kafka_timestamp_type", IntegerType(), True),
        StructField("kafka_timestamp_ms", LongType(), True),
        StructField("kafka_key", StringType(), True),
        StructField(
            "kafka_headers",
            ArrayType(header_schema),
            True
        )
    ])


def bronze_outer_schema() -> StructType:
    """
    Return the stable outer schema.

    The Debezium payload is represented as a JSON string
    in this schema only when we explicitly convert it
    to raw JSON during ingestion.

    For normal Bronze reading, use the inferred-schema
    reader so that the complete nested Debezium payload
    remains available.
    """

    return StructType([
        StructField(
            "bronze_metadata",
            bronze_metadata_schema(),
            False
        ),
        StructField(
            "ingestion_timestamp_utc",
            StringType(),
            False
        ),
        StructField(
            "debezium_payload_json",
            StringType(),
            True
        )
    ])
