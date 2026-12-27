
"""
FinCore 360 - Delta Lake Silver Writer

Writes structured Spark DataFrames as Delta tables.

Supports:
- Initial full rebuild using overwrite
- Incremental batch writes using append
- Schema validation
- Delta table path generation
"""

import logging

from pathlib import Path
from pyspark.sql import DataFrame


logger = logging.getLogger("fincore.silver.delta_writer")


ALLOWED_WRITE_MODES = {
    "overwrite",
    "append"
}


def build_silver_table_path(
    silver_root: Path,
    schema_name: str,
    table_name: str
) -> Path:
    """
    Construct the Delta table storage path.
    """

    return (
        Path(silver_root)
        / schema_name
        / table_name
    )


def write_silver_delta(
    dataframe: DataFrame,
    silver_root: Path,
    schema_name: str,
    table_name: str,
    write_mode: str = "overwrite"
) -> Path:
    """
    Write a DataFrame as a Delta table.

    The caller must choose overwrite or append
    intentionally.
    """

    if write_mode not in ALLOWED_WRITE_MODES:
        raise ValueError(
            f"Unsupported write mode: {write_mode}"
        )

    if not dataframe.columns:
        raise ValueError(
            "Cannot write a DataFrame with no columns."
        )

    output_path = build_silver_table_path(
        silver_root,
        schema_name,
        table_name
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    logger.info(
        "Writing Silver Delta table: %s.%s",
        schema_name,
        table_name
    )

    (
        dataframe.write
        .format("delta")
        .mode(write_mode)
        .option("overwriteSchema", "true" if write_mode == "overwrite" else "false")
        .save(str(output_path))
    )

    logger.info(
        "Silver Delta write completed: %s",
        output_path
    )

    return output_path
