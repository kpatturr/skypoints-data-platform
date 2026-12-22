import argparse

from datetime import date

from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)

from src.pipelines.gold_pipeline import (
    COUNTRY_TABLES,
    run_gold_pipeline,
    validate_gold_tables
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
        "SkyPoints Gold Pipeline"
    )

    try:

        create_tables(spark)

        run_gold_pipeline(
            spark,
            args.as_of
        )

        validate_gold_tables(spark)

        print("\nCountry table summary")

        for country, table in (
            COUNTRY_TABLES.items()
        ):

            count = spark.table(
                table
            ).count()

            print(
                f"{country}: {count} members"
            )

        print("\nCurrent Members")

        spark.sql(
            """
            SELECT
                member_id,
                member_name,
                country_code,
                age,
                stale_member
            FROM silver.members_current
            ORDER BY
                country_code,
                member_id
            """
        ).show(truncate=False)

        print(
            "Gold pipeline completed."
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()