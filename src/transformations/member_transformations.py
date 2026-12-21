from functools import reduce

from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import (
    load_source_config
)

from src.transformations.date_utils import (
    clean_string,
    parse_date,
    calculate_age,
    calculate_stale_member
)


def transform_source(
    bronze_df,
    source
):

    mapping = source["mapping"]

    date_format = source["date_format"]

    compact_date = source.get(
        "compact_date",
        False
    )

    df = bronze_df.filter(
        F.col("source_system")
        == source["source_system"]
    )

    df = df.withColumn(
        "_fields",
        F.from_json(
            F.col("raw_payload"),
            "MAP<STRING, STRING>"
        )
    )

    def source_value(field):

        original_name = mapping.get(
            field
        )

        if original_name is None:

            return F.lit(None).cast(
                "string"
            )

        return clean_string(
            F.element_at(
                F.col("_fields"),
                F.lit(original_name)
            )
        )

    df = df.select(

        "batch_id",
        "source_system",
        "source_file",
        "record_hash",
        "ingested_at",
        "raw_payload",

        source_value("member_id")
        .alias("member_id"),

        source_value("global_member_id")
        .alias("global_member_id"),

        source_value("member_name")
        .alias("member_name"),

        source_value("enrollment_date")
        .alias("enrollment_date_raw"),

        source_value("last_flight_date")
        .alias("last_flight_date_raw"),

        source_value("dob")
        .alias("dob_raw"),

        F.upper(
            source_value("tier_code")
        ).alias("tier_code"),

        source_value("agent_name")
        .alias("agent_name"),

        source_value("state")
        .alias("state"),

        F.upper(
            clean_string(
                F.col("source_country")
            )
        ).alias("country_code"),

        source_value("postal_code")
        .alias("postal_code"),

        source_value("is_active")
        .alias("is_active_raw"),

        F.upper(
            source_value("member_type")
        ).alias("member_type"),

        source_value("source_updated_at")
        .alias("source_updated_at_raw")
    )

    df = (
        df.withColumn(
            "enrollment_date",
            parse_date(
                F.col("enrollment_date_raw"),
                date_format,
                compact_date
            )
        )
        .withColumn(
            "last_flight_date",
            parse_date(
                F.col("last_flight_date_raw"),
                date_format,
                compact_date
            )
        )
        .withColumn(
            "dob",
            parse_date(
                F.col("dob_raw"),
                date_format,
                compact_date
            )
        )
        .withColumn(
            "source_updated_at",
            F.try_to_timestamp(
                F.col("source_updated_at_raw")
            )
        )
    )

    active_value = F.upper(
        F.col("is_active_raw")
    )

    df = df.withColumn(
        "is_active",
        F.when(
            active_value.isin(
                "A", "Y", "TRUE", "1"
            ),
            True
        ).when(
            active_value.isin(
                "I", "N", "FALSE", "0"
            ),
            False
        )
    )

    return df

def add_member_key(df):

    return df.withColumn(

        "member_key",

        F.when(
            F.col("global_member_id")
            .isNotNull(),

            F.concat(
                F.lit("global:"),
                F.col("global_member_id")
            )

        ).otherwise(

            F.concat(
                F.lit("local:"),
                F.col("source_system"),
                F.lit(":"),
                F.col("member_id")
            )
        )
    )


def add_derived_columns(
    df,
    as_of_date
):

    return (
        df.withColumn(
            "as_of_date",
            F.lit(as_of_date).cast("date")
        )
        .withColumn(
            "age",
            calculate_age(
                F.col("dob"),
                F.col("as_of_date")
            )
        )
        .withColumn(
            "stale_member",
            calculate_stale_member(
                F.col("last_flight_date"),
                F.col("as_of_date")
            )
        )
    )


def transform_members(
    spark,
    as_of_date,
    batch_id=None
):

    config = load_source_config()

    bronze_df = spark.table(
        "bronze.members_raw"
    )

    if batch_id is not None:

        bronze_df = bronze_df.filter(
            F.col("batch_id") == batch_id
        )

    sources = config["members"]

    known_systems = [
        source["source_system"]
        for source in sources
    ]

    unknown = bronze_df.filter(
        ~F.col("source_system").isin(
            known_systems
        )
    )

    if unknown.limit(1).count():

        raise ValueError(
            "Unconfigured source system"
        )

    frames = [

        transform_source(
            bronze_df,
            source
        )

        for source in sources
    ]

    combined = reduce(
        lambda left, right:
            left.unionByName(right),
        frames
    )

    combined = add_member_key(
        combined
    )

    combined = add_derived_columns(
        combined,
        as_of_date
    )

    return combined