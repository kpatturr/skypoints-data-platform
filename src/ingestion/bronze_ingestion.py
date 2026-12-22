import hashlib
import yaml
import os

from pathlib import Path

from pyspark.sql import functions as F

from src.utils.spark_session import (
    PROJECT_ROOT,
    get_lake_root
)


RAW_ROOT = PROJECT_ROOT / "data/raw"

def get_raw_root():

    configured_path = os.getenv(
        "SKYPOINTS_RAW_ROOT"
    )

    if configured_path:

        return Path(
            configured_path
        ).resolve()

    return RAW_ROOT.resolve()

CONFIG_PATH = (
    PROJECT_ROOT / "config/sources.yaml"
)


def load_source_config():

    with CONFIG_PATH.open(
        encoding="utf-8"
    ) as file:

        return yaml.safe_load(file)


def generate_batch_id(
    path,
    source_system
):

    with path.open("rb") as file:

        file_hash = hashlib.file_digest(
            file,
            "sha256"
        ).hexdigest()

    identity = (
        f"{source_system}:"
        f"{path.name}:"
        f"{file_hash}"
    )

    return hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()


def write_to_delta(
    df,
    table_name,
    batch_id
):

    table_path = (
    get_lake_root()
    / table_name.replace(".", "/")
    )

    transaction_id = (
        f"skypoints:{table_name}:"
        f"{batch_id}"
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .option(
            "txnAppId",
            transaction_id
        )
        .option("txnVersion", 0)
        .save(table_path.as_uri())
    )


def ingest_members(spark, source):

    filename = source["filename"]

    source_system = (
        source["source_system"]
    )

    country = source["country"]

    path = (
        get_raw_root()
        / "members"
        / filename
    )

    batch_id = generate_batch_id(
        path,
        source_system
    )

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .csv(path.as_uri())
    )

    source_columns = [
        F.col(f"`{column}`")
        for column in df.columns
    ]

    payload_df = df.select(

        F.to_json(
            F.struct(*source_columns),
            {
                "ignoreNullFields":
                    "false"
            }
        ).alias("raw_payload")
    )

    bronze_df = payload_df.select(

        F.lit(batch_id)
        .alias("batch_id"),

        F.lit(source_system)
        .alias("source_system"),

        F.lit(filename)
        .alias("source_file"),

        F.lit(country)
        .alias("source_country"),

        F.col("raw_payload"),

        F.sha2(
            F.col("raw_payload"),
            256
        ).alias("record_hash"),

        F.current_timestamp()
        .alias("ingested_at")
    )

    write_to_delta(
        bronze_df,
        "bronze.members_raw",
        batch_id
    )

    print(
        f"Processed member file: "
        f"{filename}"
    )


def ingest_redemptions(spark, source):

    filename = source["filename"]

    source_system = (
        source["source_system"]
    )

    path = (
        get_raw_root()
        / "redemptions"
        / filename
    )

    batch_id = generate_batch_id(
        path,
        source_system
    )

    payload_df = (
        spark.read
        .text(
            path.as_uri(),
            wholetext=True
        )
        .withColumnRenamed(
            "value",
            "raw_payload"
        )
    )

    bronze_df = payload_df.select(

        F.lit(batch_id)
        .alias("batch_id"),

        F.lit(source_system)
        .alias("source_system"),

        F.lit(filename)
        .alias("source_file"),

        F.col("raw_payload"),

        F.sha2(
            F.col("raw_payload"),
            256
        ).alias("record_hash"),

        F.current_timestamp()
        .alias("ingested_at")
    )

    write_to_delta(
        bronze_df,
        "bronze.redemptions_raw",
        batch_id
    )

    print(
        f"Processed redemption file: "
        f"{filename}"
    )


def run_bronze_ingestion(spark):

    config = load_source_config()

    for source in config["members"]:

        ingest_members(
            spark,
            source
        )

    for source in config["redemptions"]:

        ingest_redemptions(
            spark,
            source
        )