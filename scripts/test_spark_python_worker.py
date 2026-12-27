import os
import sys

from pyspark.sql import SparkSession

print("Python executable:", sys.executable)
print("Python version:", sys.version)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("FinCorePythonWorkerTest")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

try:
    result = (
        spark.sparkContext
        .parallelize([1, 2, 3, 4], 2)
        .map(lambda x: x * x)
        .collect()
    )

    print("Python worker result:", result)
    assert result == [1, 4, 9, 16]
    print("PYTHON_WORKER_TEST=PASS")

finally:
    spark.stop()
