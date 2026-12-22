import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession
from delta import (
    configure_spark_with_delta_pip
)


PROJECT_ROOT = (
    Path(__file__).resolve().parents[2]
)

LAKE_ROOT = PROJECT_ROOT / "data/lake"

def get_lake_root():

    configured_path = os.getenv(
        "SKYPOINTS_LAKE_ROOT"
    )

    if configured_path:

        return Path(
            configured_path
        ).resolve()

    return LAKE_ROOT.resolve()


def create_spark_session(
    app_name="SkyPoints Data Platform"
):

    os.environ["PYSPARK_PYTHON"] = (
        sys.executable
    )

    lake_root = get_lake_root()

    lake_root.mkdir(
        parents=True,
        exist_ok=True
    )

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(
            os.getenv(
                "SPARK_MASTER",
                "local[2]"
            )
        )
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
        .config(
            "spark.sql.catalogImplementation",
            "in-memory"
        )
        .config(
            "spark.sql.warehouse.dir",
            str(lake_root / "_warehouse")
        )
        .config(
            "spark.sql.shuffle.partitions",
            "4"
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )
    )

    spark = (
        configure_spark_with_delta_pip(
            builder
        ).getOrCreate()
    )

    spark.sparkContext.setLogLevel(
        "WARN"
    )

    return spark