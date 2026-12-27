
"""
FinCore 360 - Business Record Extractor

Extracts source business columns from the Debezium
after image for inserts, updates and snapshots.

For delete events, the before image is retained as
the business record so the deleted primary key can
still be identified.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


METADATA_COLUMNS = [
    "event_id",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "operation",
    "source_database",
    "source_schema",
    "source_table",
    "source_lsn",
    "source_timestamp_ms",
    "debezium_timestamp_ms",
    "snapshot_indicator",
    "ingestion_timestamp_utc",
    "_bronze_source_file"
]


def extract_business_record(
    parsed_df: DataFrame
) -> DataFrame:
    """
    Extract business columns from the Debezium event.

    For normal events:
        business_record = after

    For deletes:
        business_record = before

    Both original images are preserved separately.
    """

    business_df = (
        parsed_df
        .withColumn(
            "_business_record",
            F.when(
                F.col("operation") == "d",
                F.col("before")
            ).otherwise(
                F.col("after")
            )
        )
    )

    business_columns = [
        F.col("_business_record").getField(field.name).alias(field.name)
        for field in business_df
            .select("_business_record.*")
            .schema.fields
    ]

    result_df = business_df.select(
        *business_columns,
        *[
            F.col(column_name)
            for column_name in METADATA_COLUMNS
            if column_name in business_df.columns
        ],
        F.col("before"),
        F.col("after")
    )

    return result_df
