from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)

from src.ingestion.bronze_ingestion import (
    run_bronze_ingestion
)


def main():

    spark = create_spark_session(
        "SkyPoints Bronze Ingestion"
    )

    try:

        create_tables(spark)

        run_bronze_ingestion(spark)

        print("\nMember ingestion summary")

        spark.sql(
            """
            SELECT
                source_country,
                COUNT(*) AS total_records
            FROM bronze.members_raw
            GROUP BY source_country
            ORDER BY source_country
            """
        ).show()

        print("\nRedemption ingestion summary")

        spark.sql(
            """
            SELECT
                source_file,
                COUNT(*) AS total_payloads
            FROM bronze.redemptions_raw
            GROUP BY source_file
            """
        ).show()

        print(
            "Bronze ingestion completed."
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()