
"""
FinCore 360 - Spark Session Manager

Creates and stops a local Spark session configured
for Delta Lake development.
"""

import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark_session(config: dict = None):

    config = config or {}

    spark_config = config.get("spark", {})

    app_name = spark_config.get(
        "application_name",
        "FinCore360-Bronze-to-Silver",
    )

    master = spark_config.get(
        "master",
        "local[2]",
    )

    driver_memory = spark_config.get(
        "driver_memory",
        "4g",
    )

    shuffle_partitions = str(
        spark_config.get("shuffle_partitions", 4)
    )

    timezone = spark_config.get(
        "timezone",
        "UTC",
    )

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config(
            "spark.driver.memory",
            driver_memory,
        )
        .config(
            "spark.pyspark.python",
            sys.executable,
        )
        .config(
            "spark.sql.shuffle.partitions",
            shuffle_partitions,
        )
        .config(
            "spark.sql.session.timeZone",
            timezone,
        )
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
    )

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark


def stop_spark_session(spark):

    if spark is not None:
        spark.stop()
