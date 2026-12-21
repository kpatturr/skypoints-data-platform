import argparse

from datetime import date

from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)

from src.transformations.member_transformations import (
    transform_members
)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        required=True
    )

    args = parser.parse_args()

    spark = create_spark_session(
        "SkyPoints Silver Preview"
    )

    try:

        create_tables(spark)

        members = transform_members(
            spark,
            args.as_of
        )

        members.select(

            "country_code",
            "member_id",
            "member_name",
            "dob",
            "age",
            "enrollment_date",
            "last_flight_date",
            "stale_member"

        ).orderBy(

            "country_code",
            "member_id"

        ).show(
            truncate=False
        )

        print("\nMember identities")

        members.select(
            "member_key",
            "member_id",
            "global_member_id"
        ).show(
            truncate=False
        )

        print(
            f"Total transformed records: "
            f"{members.count()}"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()