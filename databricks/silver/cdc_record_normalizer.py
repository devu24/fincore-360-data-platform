
"""
FinCore 360 - CDC Business Record Normalizer

Converts parsed Debezium events into rows containing:
- Business columns
- Standard CDC metadata
- Internal Bronze lineage

For DELETE events, the before image is used to obtain
the business primary key. The merge engine preserves
the existing target business values.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def normalise_cdc_records(
    parsed_df: DataFrame,
    business_columns: list,
) -> DataFrame:
    """
    Expand the appropriate Debezium image into business columns.

    parsed_df is the output of parse_debezium_events().
    business_columns are discovered PostgreSQL column names.
    """

    required = [
        "event_id",
        "operation",
        "before",
        "after",
        "source_db",
        "source_schema",
        "source_table",
        "source_lsn",
        "source_timestamp_ms",
        "debezium_timestamp_ms",
        "is_snapshot",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "ingestion_timestamp",
    ]

    missing = [
        column for column in required
        if column not in parsed_df.columns
    ]

    if missing:
        raise ValueError(
            f"Parsed CDC DataFrame is missing columns: {missing}"
        )

    # For deletes use the before image to identify the record.
    # For all other supported operations use the after image.
    business_image = F.when(
        F.col("operation") == "d",
        F.col("before"),
    ).otherwise(
        F.col("after")
    )

    normalised_df = parsed_df.withColumn(
        "_business_image",
        business_image,
    )

    # Extract the actual business columns from the struct.
    for column_name in business_columns:
        if column_name in normalised_df.columns:
            continue

        normalised_df = normalised_df.withColumn(
            column_name,
            F.col(f"_business_image.`{column_name}`"),
        )

    return normalised_df.drop("_business_image")
