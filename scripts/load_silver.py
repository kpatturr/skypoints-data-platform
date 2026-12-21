import argparse

from datetime import date

from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)

from src.pipelines.silver_pipeline import (
    run_silver_pipeline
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
        "SkyPoints Silver Pipeline"
    )

    try:

        create_tables(spark)

        run_silver_pipeline(
            spark,
            args.as_of
        )

        print("\nAccepted Members")

        spark.sql(
            """
            SELECT
                country_code,
                COUNT(*) AS total
            FROM silver.members_staging
            GROUP BY country_code
            ORDER BY country_code
            """
        ).show()

        print("\nQuarantine Records")

        spark.sql(
            """
            SELECT
                source_file,
                record_type,
                error_codes
            FROM ops.quarantine
            """
        ).show(truncate=False)

        print("\nBatch Audit")

        spark.sql(
            """
            SELECT
                pipeline_name,
                status,
                SUM(rows_read) AS total,
                SUM(rows_accepted)
                    AS accepted,
                SUM(rows_rejected)
                    AS rejected,
                SUM(rows_with_warnings)
                    AS warned
            FROM ops.batch_audit
            GROUP BY
                pipeline_name,
                status
            """
        ).show(truncate=False)

        print(
            "Silver pipeline completed."
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()