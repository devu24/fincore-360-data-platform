
"""
FinCore 360 - Phase 4 Validation

Checks:
1. Required files.
2. Python compilation.
3. Silver configuration.
4. PostgreSQL source metadata.
5. Required module imports.
6. Spark and Delta Lake availability.

This is a technical readiness check.
It does not prove that the complete Silver pipeline
has successfully processed all business records.
"""

import importlib
import json
import subprocess
import sys

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT))


REQUIRED_FILES = [
    "databricks/silver/debezium_parser.py",
    "databricks/silver/event_history_writer.py",
    "databricks/silver/table_processor.py",
    "databricks/silver/cdc_merge.py",
    "databricks/silver/cdc_ordering.py",
    "databricks/silver/cdc_tombstone.py",
    "databricks/silver/current_state_manager.py",
    "databricks/silver/checkpoint_manager.py",
    "databricks/silver/reconciliation.py",
    "databricks/silver/silver_audit.py",
    "databricks/silver/run_silver_pipeline.py",
    "databricks/schemas/source_registry.py",
    "databricks/pyspark/spark_session.py",
    "config/dev/silver-config.json",
]


def check_files():

    print("\n1. Checking required files")

    missing = []

    for relative_path in REQUIRED_FILES:

        path = ROOT / relative_path

        if path.exists():
            print(f"[PASS] {relative_path}")
        else:
            print(f"[FAIL] {relative_path}")
            missing.append(relative_path)

    return len(missing) == 0


def check_python_compilation():

    print("\n2. Checking Python compilation")

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "compileall",
            "-q",
            str(ROOT / "databricks"),
            str(ROOT / "scripts"),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )

    if result.returncode == 0:
        print("[PASS] Python compilation")
        return True

    print("[FAIL] Python compilation")
    print(result.stdout)
    print(result.stderr)

    return False


def load_config():

    print("\n3. Checking Silver configuration")

    config_path = (
        ROOT / "config/dev/silver-config.json"
    )

    try:

        with config_path.open(
            encoding="utf-8"
        ) as file:

            config = json.load(file)

        required_paths = [
            "bronze_root",
            "silver_root",
            "current_state_root",
            "quarantine_root",
            "checkpoint_root",
            "log_root",
        ]

        for key in required_paths:

            if key not in config["paths"]:
                raise ValueError(
                    f"Missing paths.{key}"
                )

        if len(config["source_tables"]) != 8:
            raise ValueError(
                "Expected eight configured source tables."
            )

        print("[PASS] Silver configuration")
        print("[PASS] Eight source tables configured")

        return config

    except Exception as exc:

        print(
            f"[FAIL] Configuration: {exc}"
        )

        return None


def check_source_metadata(config):

    print("\n4. Checking PostgreSQL source metadata")

    if config is None:
        return False

    try:

        from databricks.schemas.source_schema_loader import (
            get_all_source_metadata,
        )

        metadata = get_all_source_metadata(
            config["source_tables"]
        )

        if not metadata:
            raise ValueError(
                "No PostgreSQL metadata returned."
            )

        for item in metadata:

            table_id = (
                f"{item['schema']}."
                f"{item['table']}"
            )

            if not item.get("primary_key"):
                raise ValueError(
                    f"Missing primary key: {table_id}"
                )

            print(
                f"[PASS] {table_id} "
                f"PK={item['primary_key']}"
            )

        return True

    except Exception as exc:

        print(
            f"[FAIL] Source metadata: {exc}"
        )

        return False


def check_imports():

    print("\n5. Checking module imports")

    modules = [
        "databricks.silver.debezium_parser",
        "databricks.silver.event_history_writer",
        "databricks.silver.table_processor",
        "databricks.silver.cdc_merge",
        "databricks.silver.cdc_ordering",
        "databricks.silver.cdc_tombstone",
        "databricks.silver.current_state_manager",
        "databricks.silver.checkpoint_manager",
        "databricks.silver.reconciliation",
        "databricks.silver.silver_audit",
        "databricks.silver.run_silver_pipeline",
        "databricks.schemas.source_registry",
    ]

    success = True

    for module in modules:

        try:

            importlib.import_module(module)

            print(f"[PASS] {module}")

        except Exception as exc:

            success = False

            print(
                f"[FAIL] {module}: {exc}"
            )

    return success


def check_spark_delta():

    print("\n6. Checking Spark and Delta Lake")

    spark = None

    try:

        from databricks.pyspark.spark_session import (
            create_spark_session,
        )

        from delta.tables import DeltaTable

        config_path = (
            ROOT / "config/dev/silver-config.json"
        )

        with config_path.open(
            encoding="utf-8"
        ) as file:

            config = json.load(file)

        spark = create_spark_session(config)

        print(
            f"[PASS] Spark started: {spark.version}"
        )

        print(
            f"[PASS] Delta Lake import: {DeltaTable}"
        )

        test_path = (
            ROOT / "silver/check_validation_delta"
        )

        if test_path.exists():

            import shutil
            shutil.rmtree(test_path)

        test_df = spark.sql(
            """
            SELECT 1 AS id, 'FinCore' AS name
            UNION ALL
            SELECT 2 AS id, 'Silver' AS name
            """
        )

        (
            test_df.write
            .format("delta")
            .mode("overwrite")
            .save(str(test_path))
        )

        read_df = (
            spark.read
            .format("delta")
            .load(str(test_path))
        )

        count = read_df.count()

        if count != 2:
            raise ValueError(
                "Delta read/write count mismatch."
            )

        print("[PASS] Delta write/read test")

        return True

    except Exception as exc:

        print(
            f"[FAIL] Spark/Delta: {exc}"
        )

        return False

    finally:

        if spark is not None:
            spark.stop()

        test_path = (
            ROOT / "silver/check_validation_delta"
        )

        if test_path.exists():

            import shutil
            shutil.rmtree(test_path)


def main():

    print("=" * 60)
    print("FINCORE 360 - PHASE 4 VALIDATION")
    print("=" * 60)

    results = {}

    results["files"] = check_files()

    results["compilation"] = (
        check_python_compilation()
    )

    config = load_config()

    results["configuration"] = (
        config is not None
    )

    results["source_metadata"] = (
        check_source_metadata(config)
    )

    results["imports"] = check_imports()

    results["spark_delta"] = (
        check_spark_delta()
    )

    print("\n" + "=" * 60)
    print("VALIDATION SUMMARY")
    print("=" * 60)

    for name, passed in results.items():

        status = "PASS" if passed else "FAIL"

        print(f"{name}: {status}")

    all_passed = all(results.values())

    if all_passed:

        print(
            "\nPHASE 4 TECHNICAL VALIDATION PASSED"
        )

        print(
            "The complete business-data pipeline "
            "still requires a controlled runtime test."
        )

        return 0

    print(
        "\nPHASE 4 VALIDATION FAILED"
    )

    return 1


if __name__ == "__main__":

    raise SystemExit(main())
