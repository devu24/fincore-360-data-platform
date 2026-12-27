
"""
FinCore 360 - Data Type Conversion Error Detection

Detects values that fail conversion to the discovered
PostgreSQL source schema.

The original value is retained in an error detail column
for investigation and quarantine.
"""

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def detect_cast_errors(
    df: DataFrame,
    source_metadata: dict,
):
    """
    Return:
        valid_df
        invalid_df

    A cast error occurs when:
        - Original value is not NULL.
        - Cast value becomes NULL.

    This is a basic conversion check. It does not replace
    business-specific validation rules.
    """

    original_columns = set(df.columns)
    working_df = df

    error_conditions = []

    for field in source_metadata["spark_schema"].fields:
        column_name = field.name

        if column_name not in original_columns:
            continue

        original_column = F.col(column_name)
        cast_column = original_column.cast(field.dataType)

        error_condition = (
            original_column.isNotNull()
            & cast_column.isNull()
        )

        error_conditions.append(
            F.when(
                error_condition,
                F.lit(column_name),
            )
        )

    if not error_conditions:
        return working_df, working_df.limit(0)

    error_array = F.array(*error_conditions)

    working_df = working_df.withColumn(
        "_cast_error_columns",
        F.filter(
            error_array,
            lambda item: item.isNotNull(),
        ),
    )

    invalid_df = working_df.filter(
        F.size(F.col("_cast_error_columns")) > 0
    )

    valid_df = working_df.filter(
        F.size(F.col("_cast_error_columns")) == 0
    )

    return valid_df, invalid_df
