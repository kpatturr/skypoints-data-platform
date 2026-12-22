import pytest

from datetime import date

from main import run_pipeline

from src.pipelines.gold_pipeline import (
    COUNTRY_TABLES
)

from src.utils.spark_session import (
    PROJECT_ROOT
)


AS_OF_DATE = date(2026, 12, 21)


@pytest.fixture(scope="module")
def loaded(spark):

    run_pipeline(
        spark,
        AS_OF_DATE
    )

    return spark


def get_counts(spark):

    tables = [

        "bronze.members_raw",

        "bronze.redemptions_raw",

        "silver.members_staging",

        "silver.members_current",

        "silver.redemptions",

        "ops.quarantine",

        "ops.batch_audit"
    ]

    return {

        table: spark.table(table).count()

        for table in tables
    }


def test_end_to_end_pipeline(loaded):

    spark = loaded

    assert get_counts(spark) == {

        "bronze.members_raw": 6,

        "bronze.redemptions_raw": 1,

        "silver.members_staging": 3,

        "silver.members_current": 3,

        "silver.redemptions": 2,

        "ops.quarantine": 6,

        "ops.batch_audit": 7
    }

    expected_countries = {

        "AUS": 1,

        "IND": 1,

        "USA": 1,

        "CAN": 0,

        "PHL": 0
    }

    for country, table in (
        COUNTRY_TABLES.items()
    ):

        assert spark.table(
            table
        ).count() == expected_countries[country]

    errors = spark.sql(
        """
        SELECT explode(error_codes) AS error
        FROM ops.quarantine
        """
    ).collect()

    error_codes = [

        row["error"]

        for row in errors
    ]

    assert (
        "INVALID_ENROLLMENT_DATE"
        in error_codes
    )

    assert error_codes.count(
        "DUPLICATE_MEMBER_EVENT"
    ) == 2

    assert (
        "NEGATIVE_MILES"
        in error_codes
    )

    assert error_codes.count(
        "DUPLICATE_TRANSACTION_ID"
    ) == 2

    miles = spark.sql(
        """
        SELECT SUM(miles_redeemed) AS total
        FROM silver.redemptions
        """
    ).first()

    assert miles["total"] == 150

    join_path = (

        PROJECT_ROOT

        / "sql/queries"

        / "redemptions_with_members.sql"
    )

    query = join_path.read_text(
        encoding="utf-8"
    ).strip().rstrip(";")

    joined = spark.sql(query)

    assert joined.count() == 2

    assert joined.filter(
        "member_match_status = 'UNMATCHED'"
    ).count() == 2

    assert spark.table(
        "ops.batch_audit"
    ).filter(
        "status != 'COMPLETED'"
    ).count() == 0


def test_pipeline_idempotency(loaded):

    spark = loaded

    before = get_counts(spark)

    run_pipeline(
        spark,
        AS_OF_DATE
    )

    after = get_counts(spark)

    assert before == after