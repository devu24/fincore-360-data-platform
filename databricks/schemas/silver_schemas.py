
"""
FinCore 360 - Silver Schema Utilities

Reusable Spark data types and schema-building helpers.

Table-specific Silver schemas will be defined using
the actual PostgreSQL source definitions.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    IntegerType,
    LongType,
    DecimalType,
    TimestampType,
    DateType
)


# Standard reusable financial data types.

FINANCIAL_AMOUNT = DecimalType(20, 2)

HIGH_PRECISION_AMOUNT = DecimalType(24, 6)

EXCHANGE_RATE = DecimalType(20, 8)

PERCENTAGE = DecimalType(10, 4)

IDENTIFIER = StringType()

UTC_TIMESTAMP = TimestampType()


def create_customer_schema() -> StructType:
    """
    Initial customer schema template.

    Final business columns will be aligned to the
    PostgreSQL banking.customers source DDL.
    """

    return StructType([
        StructField("customer_id", StringType(), False)
    ])


def create_account_schema() -> StructType:
    """
    Initial account schema template.
    """

    return StructType([
        StructField("account_id", StringType(), False)
    ])


def create_transaction_schema() -> StructType:
    """
    Initial transaction schema template.
    """

    return StructType([
        StructField("transaction_id", StringType(), False)
    ])


def create_loan_schema() -> StructType:
    """
    Initial loan schema template.
    """

    return StructType([
        StructField("loan_id", StringType(), False)
    ])


def create_card_schema() -> StructType:
    """
    Initial credit card schema template.
    """

    return StructType([
        StructField("card_id", StringType(), False)
    ])
