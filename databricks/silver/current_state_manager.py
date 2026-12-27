
"""
FinCore 360
Phase 4 - Silver Current-State Table Manager

Responsibilities:
1. Build consistent Delta table paths.
2. Check whether a current-state Delta table exists.
3. Initialise an empty Delta table with a supplied schema.
4. Read current-state tables.
5. Return active records without deleted records.
6. Return deleted records for audit and investigation.
"""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def get_current_state_path(
    current_state_root: str,
    schema_name: str,
    table_name: str,
) -> str:
    """
    Build a standard directory path for a current-state table.

    Example:
        silver/current_state/banking/customers
    """

    if not schema_name or not table_name:
        raise ValueError(
            "Schema name and table name are required."
        )

    return str(
        Path(current_state_root)
        / schema_name
        / table_name
    )


def current_state_table_exists(
    spark: SparkSession,
    table_path: str,
) -> bool:
    """Check whether a Delta table exists at the supplied path."""

    return DeltaTable.isDeltaTable(
        spark,
        str(table_path),
    )


def initialise_current_state_table(
    spark: SparkSession,
    table_path: str,
    schema: StructType,
) -> None:
    """
    Create an empty Delta table using the supplied schema.

    This function does not overwrite an existing table.

    The schema should contain:
        - Business columns
        - CDC event metadata
        - _is_deleted
        - _delete_event_id
        - _delete_timestamp
        - CDC ordering metadata
    """

    if not isinstance(schema, StructType):
        raise TypeError(
            "schema must be a PySpark StructType."
        )

    if current_state_table_exists(spark, table_path):
        return

    empty_df = spark.createDataFrame(
        [],
        schema,
    )

    (
        empty_df.write
        .format("delta")
        .mode("errorifexists")
        .save(str(table_path))
    )


def validate_current_state_schema(
    spark: SparkSession,
    table_path: str,
    expected_schema: StructType,
) -> dict:
    """
    Compare the existing Delta table schema with the expected schema.

    This initial validation checks field names and data types.
    It does not automatically alter the Delta table.
    """

    if not current_state_table_exists(spark, table_path):
        raise FileNotFoundError(
            f"Current-state Delta table does not exist: {table_path}"
        )

    actual_schema = (
        spark.read
        .format("delta")
        .load(str(table_path))
        .schema
    )

    actual_fields = {
        field.name: field.dataType.simpleString()
        for field in actual_schema.fields
    }

    expected_fields = {
        field.name: field.dataType.simpleString()
        for field in expected_schema.fields
    }

    missing_fields = [
        name
        for name in expected_fields
        if name not in actual_fields
    ]

    unexpected_fields = [
        name
        for name in actual_fields
        if name not in expected_fields
    ]

    type_mismatches = {
        name: {
            "expected": expected_fields[name],
            "actual": actual_fields[name],
        }
        for name in expected_fields
        if name in actual_fields
        and expected_fields[name] != actual_fields[name]
    }

    return {
        "is_valid": (
            not missing_fields
            and not unexpected_fields
            and not type_mismatches
        ),
        "missing_fields": missing_fields,
        "unexpected_fields": unexpected_fields,
        "type_mismatches": type_mismatches,
    }


def read_current_state_table(
    spark: SparkSession,
    table_path: str,
) -> DataFrame:
    """Read the complete current-state Delta table."""

    if not current_state_table_exists(spark, table_path):
        raise FileNotFoundError(
            f"Current-state Delta table not found: {table_path}"
        )

    return (
        spark.read
        .format("delta")
        .load(str(table_path))
    )


def read_active_records(
    spark: SparkSession,
    table_path: str,
) -> DataFrame:
    """
    Return records that have not been logically deleted.

    Deleted records remain stored in the Delta table.
    This function filters them from normal business use.
    """

    df = read_current_state_table(
        spark,
        table_path,
    )

    if "_is_deleted" not in df.columns:
        raise ValueError(
            "Current-state table is missing _is_deleted."
        )

    return df.filter(
        F.coalesce(
            F.col("_is_deleted"),
            F.lit(False),
        ) == F.lit(False)
    )


def read_deleted_records(
    spark: SparkSession,
    table_path: str,
) -> DataFrame:
    """Return records marked as deleted."""

    df = read_current_state_table(
        spark,
        table_path,
    )

    if "_is_deleted" not in df.columns:
        raise ValueError(
            "Current-state table is missing _is_deleted."
        )

    return df.filter(
        F.col("_is_deleted") == F.lit(True)
    )


def create_active_temp_view(
    spark: SparkSession,
    table_path: str,
    view_name: str,
) -> None:
    """
    Create a Spark temporary view containing active records only.

    Example view name:
        banking_customers_active
    """

    if not view_name.replace("_", "").isalnum():
        raise ValueError(
            "View name must contain only letters, numbers and underscores."
        )

    active_df = read_active_records(
        spark,
        table_path,
    )

    active_df.createOrReplaceTempView(
        view_name
    )
