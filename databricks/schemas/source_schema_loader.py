"""
FinCore 360
Phase 4 - PostgreSQL source schema discovery

Purpose:
1. Connect to the local PostgreSQL source database.
2. Read column names and data types from information_schema.
3. Discover each table's primary key.
4. Convert PostgreSQL types into PySpark data types.
5. Return metadata that the Silver pipeline can use.

Important:
This module reads database metadata only. It does not modify source tables.
"""

import os
from decimal import Decimal

import psycopg2
from dotenv import load_dotenv

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Load settings from the project's root .env file.
load_dotenv()


def get_postgres_connection():
    """
    Open a connection to the local PostgreSQL database.

    The credentials are read from .env.
    Never print or log the password.
    """

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "fincore_dev"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=10,
    )


def postgres_type_to_spark(
    data_type: str,
    udt_name: str,
    precision,
    scale,
):
    """
    Convert PostgreSQL column types into PySpark types.

    PostgreSQL numeric columns retain their precision and scale
    wherever possible.
    """

    normalised_type = (data_type or "").lower()
    normalised_udt = (udt_name or "").lower()

    if normalised_type in ("character varying", "character", "text"):
        return StringType()

    if normalised_type == "uuid":
        return StringType()

    if normalised_type == "json" or normalised_type == "jsonb":
        return StringType()

    if normalised_type == "boolean":
        return BooleanType()

    if normalised_type == "smallint":
        return ShortType()

    if normalised_type == "integer":
        return IntegerType()

    if normalised_type == "bigint":
        return LongType()

    if normalised_type in ("real",):
        return DoubleType()

    if normalised_type in ("double precision",):
        return DoubleType()

    if normalised_type in ("numeric", "decimal"):
        safe_precision = int(precision or 38)
        safe_scale = int(scale or 0)

        # Spark DecimalType supports precision up to 38.
        safe_precision = min(max(safe_precision, 1), 38)
        safe_scale = min(max(safe_scale, 0), safe_precision)

        return DecimalType(safe_precision, safe_scale)

    if normalised_type == "date":
        return DateType()

    if normalised_type in (
        "timestamp without time zone",
        "timestamp with time zone",
    ):
        return TimestampType()

    if normalised_type == "bytea":
        return BinaryType()

    if normalised_type == "ARRAY" or normalised_udt.startswith("_"):
        # Keep complex source arrays as JSON/string representations
        # during initial ingestion. We can model them explicitly later.
        return StringType()

    # Safe fallback for types not explicitly mapped.
    return StringType()


def get_table_metadata(schema_name: str, table_name: str) -> dict:
    """
    Retrieve the columns and primary key for one PostgreSQL table.

    Returns:
    {
        "schema": "banking",
        "table": "customers",
        "primary_key": ["customer_id"],
        "columns": [...],
        "spark_schema": StructType(...)
    }
    """

    connection = get_postgres_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    c.column_name,
                    c.data_type,
                    c.udt_name,
                    c.is_nullable,
                    c.numeric_precision,
                    c.numeric_scale,
                    c.ordinal_position
                FROM information_schema.columns c
                WHERE c.table_schema = %s
                  AND c.table_name = %s
                ORDER BY c.ordinal_position
                """,
                (schema_name, table_name),
            )

            column_rows = cursor.fetchall()

            if not column_rows:
                raise ValueError(
                    f"No columns found for "
                    f"{schema_name}.{table_name}"
                )

            cursor.execute(
                """
                SELECT
                    kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                 AND tc.table_name = kcu.table_name
                WHERE tc.constraint_type = 'PRIMARY KEY'
                  AND tc.table_schema = %s
                  AND tc.table_name = %s
                ORDER BY kcu.ordinal_position
                """,
                (schema_name, table_name),
            )

            primary_key = [
                row[0] for row in cursor.fetchall()
            ]

            if not primary_key:
                raise ValueError(
                    f"No primary key found for "
                    f"{schema_name}.{table_name}"
                )

            spark_fields = []
            columns = []

            for row in column_rows:
                (
                    column_name,
                    data_type,
                    udt_name,
                    is_nullable,
                    precision,
                    scale,
                    ordinal_position,
                ) = row

                spark_type = postgres_type_to_spark(
                    data_type=data_type,
                    udt_name=udt_name,
                    precision=precision,
                    scale=scale,
                )

                nullable = is_nullable == "YES"

                spark_fields.append(
                    StructField(
                        column_name,
                        spark_type,
                        nullable=nullable,
                    )
                )

                columns.append(
                    {
                        "name": column_name,
                        "postgres_type": data_type,
                        "udt_name": udt_name,
                        "nullable": nullable,
                        "precision": precision,
                        "scale": scale,
                        "ordinal_position": ordinal_position,
                    }
                )

            return {
                "schema": schema_name,
                "table": table_name,
                "primary_key": primary_key,
                "columns": columns,
                "spark_schema": StructType(spark_fields),
            }

    finally:
        connection.close()


def get_all_source_metadata(source_tables: list) -> list:
    """
    Retrieve metadata for all configured source tables.

    Each source table must contain:
    {
        "schema": "banking",
        "table": "customers"
    }
    """

    results = []

    for source in source_tables:
        metadata = get_table_metadata(
            schema_name=source["schema"],
            table_name=source["table"],
        )

        results.append(metadata)

    return results


def metadata_to_json(metadata: dict) -> dict:
    """
    Convert metadata into a JSON-serialisable structure.

    Spark StructType objects are converted to their JSON format.
    """

    return {
        "schema": metadata["schema"],
        "table": metadata["table"],
        "primary_key": metadata["primary_key"],
        "columns": metadata["columns"],
        "spark_schema": metadata["spark_schema"].jsonValue(),
    }