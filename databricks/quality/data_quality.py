
"""
FinCore 360 - Data Quality Framework

Applies reusable quality rules to Silver records.

The framework:
- Checks mandatory fields
- Checks primary key availability
- Detects invalid records
- Captures rejection reasons
- Returns accepted and rejected DataFrames
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_required_columns(
    dataframe: DataFrame,
    required_columns: list[str]
) -> tuple[DataFrame, DataFrame]:
    """
    Separate records based on required column availability.

    Empty strings and NULL values are rejected.
    """

    missing_columns = [
        column
        for column in required_columns
        if column not in dataframe.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Required columns do not exist: {missing_columns}"
        )

    valid_condition = F.lit(True)

    for column_name in required_columns:
        valid_condition = valid_condition & (
            F.col(column_name).isNotNull()
        )

        if dict(dataframe.dtypes)[column_name] == "string":
            valid_condition = valid_condition & (
                F.trim(F.col(column_name)) != ""
            )

    accepted = dataframe.filter(valid_condition)

    rejected = (
        dataframe
        .filter(~valid_condition)
        .withColumn(
            "_rejection_reason",
            F.lit("MISSING_REQUIRED_FIELD")
        )
    )

    return accepted, rejected


def validate_positive_amount(
    dataframe: DataFrame,
    amount_column: str
) -> tuple[DataFrame, DataFrame]:
    """
    Check that an amount is strictly greater than zero.

    Use only for business fields where negative and zero
    values are not valid. Do not apply blindly to balances,
    adjustments, refunds or reversal transactions.
    """

    if amount_column not in dataframe.columns:
        raise ValueError(
            f"Amount column not found: {amount_column}"
        )

    condition = (
        F.col(amount_column).isNotNull()
        & (F.col(amount_column) > F.lit(0))
    )

    accepted = dataframe.filter(condition)

    rejected = (
        dataframe
        .filter(~condition)
        .withColumn(
            "_rejection_reason",
            F.lit("INVALID_POSITIVE_AMOUNT")
        )
    )

    return accepted, rejected


def add_quality_status(
    dataframe: DataFrame
) -> DataFrame:
    """
    Add a standard quality status field.
    """

    return dataframe.withColumn(
        "quality_status",
        F.lit("VALID")
    )


def add_quality_timestamp(
    dataframe: DataFrame
) -> DataFrame:
    """
    Record when quality processing occurred.
    """

    return dataframe.withColumn(
        "quality_checked_at_utc",
        F.current_timestamp()
    )
