
"""
FinCore 360 - Quarantine Writer

Stores rejected records separately from Silver tables.

The quarantine output is written in JSON format
so that original business values and rejection reasons
can be inspected later.
"""

import logging

from pathlib import Path
from pyspark.sql import DataFrame


logger = logging.getLogger("fincore.quality.quarantine")


def write_quarantine_records(
    dataframe: DataFrame,
    quarantine_root: Path,
    schema_name: str,
    table_name: str
) -> None:
    """
    Write rejected records to a table-specific location.

    Uses append mode so earlier rejected records are retained.
    """

    if dataframe is None:
        return

    output_path = (
        Path(quarantine_root)
        / schema_name
        / table_name
    )

    output_path.mkdir(
        parents=True,
        exist_ok=True
    )

    (
        dataframe.write
        .format("json")
        .mode("append")
        .save(str(output_path))
    )

    logger.warning(
        "Quarantine records written for %s.%s at %s",
        schema_name,
        table_name,
        output_path
    )
