
"""
FinCore 360
Phase 4 - Interim Validation: Steps 22-25

Checks:
1. Configuration file.
2. PostgreSQL connectivity.
3. All configured source tables.
4. Actual PostgreSQL columns and primary keys.
5. Spark schema generation.
6. Step 25 integration in silver_pipeline.py.

This script reads metadata only. It does not modify source data.
"""

import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from databricks.schemas.source_schema_loader import (
    get_all_source_metadata,
)

CONFIG_PATH = (
    PROJECT_ROOT
    / "config"
    / "dev"
    / "silver-config.json"
)

PIPELINE_PATH = (
    PROJECT_ROOT
    / "databricks"
    / "silver"
    / "silver_pipeline.py"
)


def report(name, success, details=""):
    status = "PASS" if success else "FAIL"
    print(f"[{status}] {name}")

    if details:
        print(f"       {details}")


def main():
    failures = 0

    print("\nFinCore 360 - Phase 4 Interim Validation")
    print("=" * 55)

    # 1. Check configuration file.
    if not CONFIG_PATH.exists():
        report(
            "Silver configuration exists",
            False,
            str(CONFIG_PATH),
        )
        return 1

    try:
        with CONFIG_PATH.open(
            "r",
            encoding="utf-8"
        ) as file:
            config = json.load(file)

        source_tables = config["source_tables"]

        report(
            "Silver configuration",
            True,
            f"{len(source_tables)} source tables configured",
        )

    except Exception as error:
        report(
            "Silver configuration",
            False,
            str(error),
        )
        return 1

    # 2. Discover PostgreSQL metadata.
    try:
        metadata = get_all_source_metadata(source_tables)

        report(
            "PostgreSQL metadata discovery",
            True,
            f"Discovered {len(metadata)} tables",
        )

    except Exception as error:
        report(
            "PostgreSQL metadata discovery",
            False,
            str(error),
        )
        return 1

    # 3. Check configured table count.
    expected_count = len(source_tables)

    if len(metadata) != expected_count:
        failures += 1

        report(
            "Configured table count",
            False,
            f"Expected {expected_count}; "
            f"discovered {len(metadata)}",
        )

    else:
        report(
            "Configured table count",
            True,
        )

    # 4. Validate columns, primary keys and Spark schemas.
    for item in metadata:

        table_name = (
            f"{item['schema']}.{item['table']}"
        )

        columns = item["columns"]
        primary_key = item["primary_key"]
        spark_schema = item["spark_schema"]

        valid = (
            len(columns) > 0
            and len(primary_key) > 0
            and len(spark_schema.fields) == len(columns)
        )

        if valid:

            report(
                table_name,
                True,
                f"{len(columns)} columns; "
                f"primary key: {', '.join(primary_key)}",
            )

        else:

            failures += 1

            report(
                table_name,
                False,
                "Missing columns, primary key "
                "or Spark schema mismatch",
            )

    # 5. Check Step 25 pipeline integration.
    if not PIPELINE_PATH.exists():

        failures += 1

        report(
            "Silver pipeline file",
            False,
            "File not found",
        )

    else:

        pipeline_code = PIPELINE_PATH.read_text(
            encoding="utf-8"
        )

        required_markers = [
            "get_all_source_metadata",
            "metadata_by_table",
            'table_metadata["primary_key"]',
        ]

        missing = [
            marker
            for marker in required_markers
            if marker not in pipeline_code
        ]

        if missing:

            failures += 1

            report(
                "Step 25 pipeline integration",
                False,
                "Missing: " + ", ".join(missing),
            )

        else:

            report(
                "Step 25 pipeline integration",
                True,
                "Metadata discovery and primary-key lookup found",
            )

    # 6. Final result.
    print("\n" + "=" * 55)

    if failures == 0:

        print("INTERIM VALIDATION PASSED")
        print("Steps 22-25 checks completed successfully.")

        return 0

    print(
        f"INTERIM VALIDATION FAILED: {failures} issue(s)"
    )

    print(
        "Resolve the reported issues before continuing."
    )

    return 1


if __name__ == "__main__":
    sys.exit(main())
