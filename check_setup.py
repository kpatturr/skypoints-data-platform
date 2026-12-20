import os
import sys

from pyspark.sql import SparkSession
from delta import (
    configure_spark_with_delta_pip
)

os.environ["PYSPARK_PYTHON"] = (
    sys.executable
)

builder = (
    SparkSession.builder
    .appName("SkyPoints Setup Test")
    .master("local[2]")
    .config(
        "spark.sql.extensions",
        "io.delta.sql."
        "DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta."
        "catalog.DeltaCatalog"
    )
)

spark = configure_spark_with_delta_pip(
    builder
).getOrCreate()

try:
    data = [
        (1, "Krishna", "IND"),
        (2, "John", "USA"),
        (3, "Mike", "AUS")
    ]

    columns = [
        "member_id",
        "name",
        "country"
    ]

    df = spark.createDataFrame(
        data,
        columns
    )

    path = "data/lake/setup_test"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(path)
    )

    result = (
        spark.read
        .format("delta")
        .load(path)
    )

    result.show()

    assert result.count() == 3

    print(
        "Delta Lake setup successful!"
    )

finally:
    spark.stop()