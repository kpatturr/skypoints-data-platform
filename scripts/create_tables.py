from src.utils.spark_session import (
    create_spark_session
)

from src.utils.table_manager import (
    create_tables
)


def main():

    spark = create_spark_session(
        "SkyPoints Table Initialization"
    )

    try:

        create_tables(spark)

        schemas = [
            "bronze",
            "silver",
            "gold",
            "ops"
        ]

        for schema in schemas:

            print(
                f"\nSchema: {schema}"
            )

            spark.sql(
                f"SHOW TABLES IN {schema}"
            ).show(truncate=False)

        spark.sql(
            """
            DESCRIBE TABLE
            silver.members_staging
            """
        ).show(
            30,
            truncate=False
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()