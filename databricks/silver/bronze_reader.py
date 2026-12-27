
"""
FinCore 360 - Bronze JSONL Reader

Reads all partition files recursively for one source table.
Preserves nested Debezium payloads and Bronze metadata.
"""

import logging

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


logger = logging.getLogger("fincore.silver.bronze_reader")


def read_bronze_table(
    spark: SparkSession,
    bronze_root: Path,
    schema_name: str,
    table_name: str
) -> DataFrame:
    """
    Read all JSONL files under one Bronze table directory.
    """

    table_path = (
        Path(bronze_root)
        / schema_name
        / table_name
    )

    if not table_path.exists():
        raise FileNotFoundError(
            f"Bronze table directory not found: {table_path}"
        )

    logger.info(
        "Reading Bronze table: %s.%s",
        schema_name,
        table_name
    )

    dataframe = (
        spark.read
        .option("recursiveFileLookup", "true")
        .option("multiLine", "false")
        .option("mode", "PERMISSIVE")
        .json(str(table_path))
    )

    dataframe = (
        dataframe
        .withColumn(
            "_bronze_source_file",
            F.input_file_name()
        )
        .withColumn(
            "_silver_source_schema",
            F.lit(schema_name)
        )
        .withColumn(
            "_silver_source_table",
            F.lit(table_name)
        )
    )

    return dataframe
