
"""
FinCore 360
Phase 4 - Financial Data Type Utilities

Responsibilities:
1. Convert financial amounts to DecimalType.
2. Convert epoch milliseconds to timestamps.
3. Convert strings to dates and timestamps.
4. Convert Boolean values consistently.
5. Trim string columns.
6. Convert empty strings into NULL.
7. Apply PostgreSQL-discovered data types to business columns.

Important:
Financial amounts must use DecimalType rather than FloatType
or DoubleType wherever exact decimal precision is required.
"""

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    DecimalType,
    DateType,
    TimestampType,
    BooleanType,
)


def cast_decimal(
    df: DataFrame,
    column_name: str,
    precision: int = 18,
    scale: int = 2,
) -> DataFrame:
    """
    Convert a column into a precise decimal value.

    Example:
        "12500.75" -> Decimal(12500.75)

    Do not use this to convert a column that is not numeric.
    """

    if column_name not in df.columns:
        return df

    decimal_type = DecimalType(
        precision=precision,
        scale=scale,
    )

    return df.withColumn(
        column_name,
        F.col(column_name).cast(decimal_type),
    )


def cast_epoch_millis_to_timestamp(
    df: DataFrame,
    source_column: str,
    target_column: str = None,
) -> DataFrame:
    """
    Convert Unix epoch milliseconds to a Spark timestamp.

    Example:
        1760000000000 -> corresponding UTC timestamp

    Spark session timezone should be UTC.
    """

    if source_column not in df.columns:
        return df

    target_column = target_column or source_column

    return df.withColumn(
        target_column,
        F.timestamp_millis(
            F.col(source_column).cast("long")
        ),
    )


def cast_date(
    df: DataFrame,
    column_name: str,
    date_format: str = None,
) -> DataFrame:
    """
    Convert a column into Spark DateType.

    If date_format is provided, it is used to parse the value.
    Otherwise Spark attempts standard date parsing.
    """

    if column_name not in df.columns:
        return df

    if date_format:
        date_expression = F.to_date(
            F.col(column_name),
            date_format,
        )
    else:
        date_expression = F.to_date(
            F.col(column_name)
        )

    return df.withColumn(
        column_name,
        date_expression,
    )


def cast_timestamp(
    df: DataFrame,
    column_name: str,
    timestamp_format: str = None,
) -> DataFrame:
    """
    Convert a source column into Spark TimestampType.
    """

    if column_name not in df.columns:
        return df

    if timestamp_format:
        timestamp_expression = F.to_timestamp(
            F.col(column_name),
            timestamp_format,
        )
    else:
        timestamp_expression = F.to_timestamp(
            F.col(column_name)
        )

    return df.withColumn(
        column_name,
        timestamp_expression,
    )


def cast_boolean(
    df: DataFrame,
    column_name: str,
) -> DataFrame:
    """
    Normalise common Boolean representations.

    Accepted true values:
        true, t, yes, y, 1

    Accepted false values:
        false, f, no, n, 0

    Unknown values become NULL rather than being
    incorrectly interpreted as False.
    """

    if column_name not in df.columns:
        return df

    normalised = F.lower(
        F.trim(F.col(column_name).cast("string"))
    )

    return df.withColumn(
        column_name,
        F.when(
            normalised.isin("true", "t", "yes", "y", "1"),
            F.lit(True),
        )
        .when(
            normalised.isin("false", "f", "no", "n", "0"),
            F.lit(False),
        )
        .otherwise(F.lit(None).cast(BooleanType())),
    )


def trim_string_columns(
    df: DataFrame,
) -> DataFrame:
    """
    Remove leading and trailing spaces from string columns.
    """

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                F.trim(F.col(field.name)),
            )

    return df


def normalise_empty_strings(
    df: DataFrame,
) -> DataFrame:
    """
    Convert empty strings and whitespace-only strings to NULL.

    Only string columns are modified.
    """

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                F.when(
                    F.trim(F.col(field.name)) == "",
                    F.lit(None).cast(StringType()),
                ).otherwise(F.trim(F.col(field.name))),
            )

    return df


def apply_source_schema(
    df: DataFrame,
    source_metadata: dict,
) -> DataFrame:
    """
    Apply the data types discovered from PostgreSQL.

    Only source business columns are cast.
    CDC metadata columns are left unchanged.

    source_metadata is returned by source_schema_loader.py.
    """

    spark_schema = source_metadata["spark_schema"]

    for field in spark_schema.fields:

        column_name = field.name

        if column_name not in df.columns:
            continue

        df = df.withColumn(
            column_name,
            F.col(column_name).cast(field.dataType),
        )

    return df


def normalise_business_dataframe(
    df: DataFrame,
    source_metadata: dict,
) -> DataFrame:
    """
    Apply standard Silver transformations to business data.

    Processing order:
    1. Trim string columns.
    2. Convert empty strings to NULL.
    3. Apply actual PostgreSQL source data types.
    """

    df = trim_string_columns(df)

    df = normalise_empty_strings(df)

    df = apply_source_schema(
        df,
        source_metadata,
    )

    return df
