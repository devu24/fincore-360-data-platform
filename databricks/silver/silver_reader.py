
"""
FinCore 360 - Silver Delta Reader

Provides reusable access to Silver Delta tables.
"""

import logging

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession


logger = logging.getLogger("fincore.silver.reader")


def read_silver_delta(
    spark: SparkSession,
    silver_root: Path,
    schema_name: str,
    table_name: str
) -> DataFrame:
    """
    Read an existing Silver Delta table.
    """

    table_path = (
        Path(silver_root)
        / schema_name
        / table_name
    )

    if not table_path.exists():
        raise FileNotFoundError(
            f"Silver Delta table does not exist: {table_path}"
        )

    logger.info(
        "Reading Silver table %s.%s",
        schema_name,
        table_name
    )

    return (
        spark.read
        .format("delta")
        .load(str(table_path))
    )
