from pyspark.sql import functions as F
from pyspark.sql.window import Window


VALID_COUNTRIES = [
    "AUS",
    "IND",
    "USA",
    "CAN",
    "PHL"
]

VALID_TIERS = [
    "SLV",
    "GLD",
    "PLT"
]


def validate_members(df):

    duplicate_window = (
        Window.partitionBy(
            "batch_id",
            "member_key",
            "source_updated_at"
        )
    )

    df = df.withColumn(
        "_duplicate_count",
        F.count("*").over(
            duplicate_window
        )
    )

    member_id = F.col("member_id")
    member_name = F.col("member_name")

    enrollment = F.col(
        "enrollment_date"
    )

    flight = F.col(
        "last_flight_date"
    )

    dob = F.col("dob")
    country = F.col("country_code")
    as_of = F.col("as_of_date")

    errors = [

        F.when(
            member_id.isNull(),
            "MISSING_MEMBER_ID"
        ),

        F.when(
            member_name.isNull(),
            "MISSING_MEMBER_NAME"
        ),

        F.when(
            F.col("enrollment_date_raw")
            .isNull(),
            "MISSING_ENROLLMENT_DATE"
        ),

        F.when(
            F.col("enrollment_date_raw")
            .isNotNull()
            & enrollment.isNull(),
            "INVALID_ENROLLMENT_DATE"
        ),

        F.when(
            country.isNull()
            | ~country.isin(
                VALID_COUNTRIES
            ),
            "INVALID_COUNTRY"
        ),

        F.when(
            F.col("member_key").isNotNull()
            & (F.col("_duplicate_count") > 1),
            "DUPLICATE_MEMBER_EVENT"
        ),

        F.when(
            dob > as_of,
            "FUTURE_DOB"
        ),

        F.when(
            enrollment > as_of,
            "FUTURE_ENROLLMENT_DATE"
        ),

        F.when(
            flight > as_of,
            "FUTURE_FLIGHT_DATE"
        ),

        F.when(
            F.length(member_id) > 18,
            "INVALID_MEMBER_ID_LENGTH"
        ),

        F.when(
            F.length(member_name) > 255,
            "INVALID_MEMBER_NAME_LENGTH"
        ),

        F.when(
            F.col("source_updated_at_raw")
            .isNotNull()
            & F.col("source_updated_at")
            .isNull(),
            "INVALID_SOURCE_UPDATE_TIMESTAMP"
        ),

        F.when(
            F.col("global_member_id")
            .isNotNull()
            & F.col("source_updated_at")
            .isNull(),
            "GLOBAL_UPDATE_TIMESTAMP_REQUIRED"
        )
    ]

    warnings = [

        F.when(
            F.col("dob_raw").isNull(),
            "MISSING_DOB"
        ),

        F.when(
            F.col("dob_raw").isNotNull()
            & dob.isNull(),
            "INVALID_DOB"
        ),

        F.when(
            F.col("last_flight_date_raw")
            .isNull(),
            "MISSING_FLIGHT_DATE"
        ),

        F.when(
            F.col("last_flight_date_raw")
            .isNotNull()
            & flight.isNull(),
            "INVALID_FLIGHT_DATE"
        ),

        F.when(
            F.col("tier_code").isNotNull()
            & ~F.col("tier_code").isin(
                VALID_TIERS
            ),
            "UNKNOWN_TIER_CODE"
        ),

        F.when(
            F.col("member_type").isNotNull()
            & ~F.col("member_type").isin(
                "I", "C"
            ),
            "INVALID_MEMBER_TYPE"
        ),

        F.when(
            F.col("is_active_raw")
            .isNotNull()
            & F.col("is_active").isNull(),
            "INVALID_ACTIVE_FLAG"
        ),

        F.when(
            flight < enrollment,
            "FLIGHT_BEFORE_ENROLLMENT"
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
        .drop("_duplicate_count")
    )