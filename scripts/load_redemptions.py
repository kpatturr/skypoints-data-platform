import argparse

from datetime import date

from src.utils.spark_session import (
    create_spark_session,
    PROJECT_ROOT
)

from src.utils.table_manager import (
    create_tables
)

from src.pipelines.redemption_pipeline import (
    run_redemption_pipeline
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
        "SkyPoints Redemption Pipeline"
    )

    try:

        create_tables(spark)

        run_redemption_pipeline(
            spark,
            args.as_of
        )

        print("\nFlattened Redemptions")

        spark.sql(
            """
            SELECT
                txn_id,
                global_member_id,
                txn_date,
                partner,
                miles_redeemed,
                status,
                warnings
            FROM silver.redemptions
            ORDER BY txn_id
            """
        ).show(truncate=False)

        print("\nMembership Join")

        query_path = (

            PROJECT_ROOT

            / "sql/queries"

            / "redemptions_with_members.sql"
        )

        query = query_path.read_text(
            encoding="utf-8"
        ).strip().rstrip(";")

        spark.sql(query).show(
            truncate=False
        )

        print("\nRedemption Summary")

        spark.sql(
            """
            SELECT
                status,
                COUNT(*) AS transactions,
                SUM(miles_redeemed)
                    AS total_miles
            FROM silver.redemptions
            GROUP BY status
            ORDER BY status
            """
        ).show()

        print("\nRedemption Batch Audit")

        spark.sql(
            """
            SELECT
                status,
                rows_read,
                rows_accepted,
                rows_rejected,
                rows_with_warnings
            FROM ops.batch_audit
            WHERE pipeline_name =
                'redemption_validation'
            """
        ).show(truncate=False)

        print(
            "Redemption pipeline completed."
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()