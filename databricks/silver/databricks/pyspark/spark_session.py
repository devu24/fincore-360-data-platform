"""
FinCore 360
Phase 4 - Local Spark and Delta Lake session
"""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def create_spark_session(
    application_name: str = "FinCore360",
    master: str = "local[2]",
    driver_memory: str = "4g",
    shuffle_partitions: int = 4,
    timezone: str = "UTC",
) -> SparkSession:
    """
    Create a local Spark session configured for Delta Lake.

    local[2] means Spark can use two local worker threads.
    The memory settings are intentionally conservative for
    a laptop with 16 GB RAM.
    """

    builder = (
        SparkSession.builder
        .appName(application_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions),
        )
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", timezone)
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark


def stop_spark_session(spark: SparkSession) -> None:
    """
    Gracefully stop Spark and release local resources.
    """

    if spark is not None:
        spark.stop()