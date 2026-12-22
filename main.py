import argparse

from datetime import date

from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)

from src.ingestion.bronze_ingestion import (
    run_bronze_ingestion
)

from src.pipelines.silver_pipeline import (
    run_silver_pipeline
)

from src.pipelines.gold_pipeline import (
    run_gold_pipeline,
    validate_gold_tables
)

from src.pipelines.redemption_pipeline import (
    run_redemption_pipeline
)


def run_pipeline(spark, as_of_date):

    print("\nInitializing Delta tables")
    create_tables(spark)

    print("\nRunning Bronze ingestion")
    run_bronze_ingestion(spark)

    print("\nRunning Silver processing")
    run_silver_pipeline(
        spark,
        as_of_date
    )

    print("\nRunning Gold processing")
    run_gold_pipeline(
        spark,
        as_of_date
    )

    validate_gold_tables(spark)

    print("\nRunning redemption processing")
    run_redemption_pipeline(
        spark,
        as_of_date
    )

    print("\nPipeline execution completed")


def main():

    parser = argparse.ArgumentParser(
        description="SkyPoints Data Platform"
    )

    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        required=True
    )

    args = parser.parse_args()

    spark = create_spark_session()

    try:

        run_pipeline(
            spark,
            args.as_of
        )

        spark.sql(
            """
            SELECT
                pipeline_name,
                status,
                SUM(rows_read) AS total,
                SUM(rows_accepted) AS accepted,
                SUM(rows_rejected) AS rejected,
                SUM(rows_with_warnings) AS warned
            FROM ops.batch_audit
            GROUP BY
                pipeline_name,
                status
            ORDER BY pipeline_name
            """
        ).show(truncate=False)

    finally:

        spark.stop()


if __name__ == "__main__":

    main()