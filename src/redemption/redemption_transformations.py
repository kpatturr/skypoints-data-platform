from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.transformations.date_utils import (
    clean_string,
    parse_date
)


REDEMPTION_SCHEMA = """
    member_id STRING,
    feed_date STRING,
    redemptions ARRAY<STRUCT<
        txn_id: STRING,
        txn_date: STRING,
        partner: STRING,
        miles_redeemed: STRING,
        status: STRING
    >>,
    _corrupt_record STRING
"""


def flatten_redemptions(
    spark,
    batch_id,
    as_of_date
):

    raw = (

        spark.table(
            "bronze.redemptions_raw"
        )

        .filter(
            F.col("batch_id") == batch_id
        )
    )

    df = raw.withColumn(

        "_payload",

        F.from_json(
            F.col("raw_payload"),
            REDEMPTION_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord":
                    "_corrupt_record"
            }
        )
    )

    df = (

        df.withColumn(

            "_invalid_json",

            F.col("_payload").isNull()
            | F.col(
                "_payload._corrupt_record"
            ).isNotNull()
        )

        .withColumn(

            "global_member_id",

            clean_string(
                F.col("_payload.member_id")
            )
        )

        .withColumn(

            "feed_date",

            parse_date(
                F.col("_payload.feed_date"),
                "yyyyMMdd"
            )
        )

        .withColumn(

            "_missing_redemptions",

            F.col(
                "_payload.redemptions"
            ).isNull()
        )
    )

    valid_empty_feed = (

        ~F.col("_invalid_json")

        & ~F.col("_missing_redemptions")

        & (
            F.size(
                "_payload.redemptions"
            ) == 0
        )

        & F.col(
            "global_member_id"
        ).isNotNull()

        & F.col("feed_date").isNotNull()

        & (
            F.col("feed_date")
            <= F.lit(as_of_date)
        )
    )

    df = df.filter(
        ~valid_empty_feed
    )

    df = df.select(

        "*",

        F.posexplode_outer(
            F.col("_payload.redemptions")
        ).alias(
            "_position",
            "_txn"
        )
    )

    df = (

        df.withColumn(
            "txn_id",
            clean_string(
                F.col("_txn.txn_id")
            )
        )

        .withColumn(
            "txn_date",
            parse_date(
                F.col("_txn.txn_date"),
                "yyyyMMdd"
            )
        )

        .withColumn(
            "partner",
            clean_string(
                F.col("_txn.partner")
            )
        )

        .withColumn(
            "miles_raw",
            clean_string(
                F.col("_txn.miles_redeemed")
            )
        )

        .withColumn(
            "status",
            F.upper(
                clean_string(
                    F.col("_txn.status")
                )
            )
        )

        .withColumn(

            "miles_redeemed",

            F.when(
                F.col("miles_raw").rlike(
                    r"^-?[0-9]+$"
                ),
                F.expr(
                    "try_cast(miles_raw AS BIGINT)"
                )
            )
        )
    )

    df = df.withColumn(

        "record_hash",

        F.sha2(

            F.to_json(
                F.struct(
                    F.col("record_hash")
                    .alias("payload_hash"),

                    F.col("_position")
                    .alias("transaction_index")
                ),
                {"ignoreNullFields": "false"}
            ),

            256
        )
    )

    return df

def validate_redemptions(
    spark,
    df,
    batch_id,
    as_of_date
):

    duplicate_window = (

        Window.partitionBy(
            "batch_id",
            "txn_id"
        )
    )

    df = df.withColumn(

        "_duplicate_count",

        F.count("*").over(
            duplicate_window
        )
    )

    existing_transactions = (

        spark.table(
            "silver.redemptions"
        )

        .filter(
            F.col("batch_id") != batch_id
        )

        .select("txn_id")

        .distinct()

        .withColumn(
            "_existing_txn",
            F.lit(True)
        )
    )

    df = df.join(

        existing_transactions,

        "txn_id",

        "left"
    )

    member_lookup = (

        spark.table(
            "silver.members_current"
        )

        .filter(
            F.col("global_member_id")
            .isNotNull()
        )

        .select("global_member_id")

        .distinct()

        .withColumn(
            "_member_found",
            F.lit(True)
        )
    )

    df = df.join(

        member_lookup,

        "global_member_id",

        "left"
    )

    has_transaction = (
        F.col("_position").isNotNull()
    )

    errors = [

        F.when(
            F.col("_invalid_json"),
            "INVALID_JSON"
        ),

        F.when(
            F.col("_missing_redemptions"),
            "MISSING_REDEMPTIONS"
        ),

        F.when(
            F.col("global_member_id")
            .isNull(),
            "MISSING_MEMBER_ID"
        ),

        F.when(
            F.col("feed_date").isNull(),
            "INVALID_FEED_DATE"
        ),

        F.when(
            F.col("feed_date")
            > F.lit(as_of_date),
            "FUTURE_FEED_DATE"
        ),

        F.when(
            has_transaction
            & F.col("txn_id").isNull(),
            "MISSING_TRANSACTION_ID"
        ),

        F.when(
            has_transaction
            & F.col("txn_date").isNull(),
            "INVALID_TRANSACTION_DATE"
        ),

        F.when(
            F.col("txn_date")
            > F.col("feed_date"),
            "TRANSACTION_AFTER_FEED_DATE"
        ),

        F.when(
            has_transaction
            & F.col("miles_redeemed")
            .isNull(),
            "INVALID_MILES"
        ),

        F.when(
            F.col("miles_redeemed") < 0,
            "NEGATIVE_MILES"
        ),

        F.when(
            F.col("txn_id").isNotNull()
            & (F.col("_duplicate_count") > 1),
            "DUPLICATE_TRANSACTION_ID"
        ),

        F.when(
            F.col("_existing_txn").isNotNull(),
            "EXISTING_TRANSACTION_ID"
        )
    ]

    warnings = [

        F.when(
            F.col("global_member_id")
            .isNotNull()
            & F.col("_member_found").isNull(),
            "UNMATCHED_MEMBER"
        ),

        F.when(
            has_transaction
            & F.col("partner").isNull(),
            "MISSING_PARTNER"
        ),

        F.when(
            has_transaction
            & F.col("status").isNull(),
            "MISSING_STATUS"
        ),

        F.when(
            F.col("status").isNotNull()
            & ~F.col("status").isin(
                "PENDING",
                "COMPLETED"
            ),
            "UNKNOWN_STATUS"
        )
    ]

    return (

        df.withColumn(

            "error_codes",

            F.array_compact(
                F.array(*errors)
            )
        )

        .withColumn(

            "warnings",

            F.array_compact(
                F.array(*warnings)
            )
        )
    )