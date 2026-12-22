import hashlib

from datetime import (
    date,
    datetime,
    timezone
)

from delta.tables import DeltaTable

from src.utils.spark_session import (
    create_spark_session,
    get_lake_root
)

from src.utils.table_manager import (
    DDL_ROOT,
    execute_sql
)

from src.pipelines.gold_pipeline import (
    apply_member_events,
    validate_gold_tables
)


DEMO_CURRENT = (
    "migration_demo.members_current"
)

DEMO_COUNTRIES = {
    "IND": "migration_demo.members_india",
    "AUS": "migration_demo.members_australia"
}


def create_demo_tables(spark):

    spark.sql(
        """
        CREATE SCHEMA IF NOT EXISTS
        migration_demo
        """
    )

    template = (
        DDL_ROOT / "02_member_tables.sql"
    ).read_text(encoding="utf-8")

    tables = [
        DEMO_CURRENT,
        *DEMO_COUNTRIES.values()
    ]

    for table in tables:

        statement = template.format(
            table_name=table,
            table_path=table.replace(
                ".", "/"
            ),
            lake_root=get_lake_root().as_uri()
        )

        execute_sql(
            spark,
            statement
        )

        # Reset synthetic demo tables only.
        DeltaTable.forName(
            spark,
            table
        ).delete()


def create_event(
    spark,
    country,
    update_day,
    arrival_day
):

    event_id = (
        f"DEMO1001:{country}:"
        f"{update_day}"
    )

    record_hash = hashlib.sha256(
        event_id.encode("utf-8")
    ).hexdigest()

    event = {

        "member_key": "global:DEMO1001",
        "member_id": "DEMO1001",
        "global_member_id": "DEMO1001",
        "member_name": "Synthetic Member",

        "country_code": country,
        "tier_code": "GLD",

        "enrollment_date": date(
            2020, 1, 1
        ),

        "dob": date(
            1990, 1, 1
        ),

        "last_flight_date": date(
            2024, 1, 1
        ),

        "age": 36,
        "stale_member": True,

        "as_of_date": date(
            2026, 12, 21
        ),

        "source_updated_at": datetime(
            2026, 12, update_day,
            tzinfo=timezone.utc
        ),

        "ingested_at": datetime(
            2026, 12, arrival_day,
            tzinfo=timezone.utc
        ),

        "source_system":
            "DEMO_GLOBAL_PROFILE",

        "source_file":
            "synthetic_fixture",

        "batch_id": event_id,
        "record_hash": record_hash,
        "warnings": []
    }

    schema = spark.table(
        DEMO_CURRENT
    ).schema

    return spark.createDataFrame(
        [event],
        schema
    )

def show_state(spark, message):

    print(f"\n{message}")

    spark.table(DEMO_CURRENT).select(
        "member_id",
        "country_code",
        "source_updated_at"
    ).show(truncate=False)

    for country, table in (
        DEMO_COUNTRIES.items()
    ):

        count = spark.table(
            table
        ).count()

        print(
            f"{country}: {count}"
        )


def main():

    spark = create_spark_session(
        "SkyPoints Migration Demo"
    )

    try:

        create_demo_tables(spark)

        initial = create_event(
            spark,
            "IND",
            10,
            10
        )

        apply_member_events(
            spark,
            initial,
            DEMO_CURRENT,
            DEMO_COUNTRIES
        )

        show_state(
            spark,
            "Initial Indian member"
        )

        migration = create_event(
            spark,
            "AUS",
            20,
            20
        )

        apply_member_events(
            spark,
            migration,
            DEMO_CURRENT,
            DEMO_COUNTRIES
        )

        show_state(
            spark,
            "Member moved to Australia"
        )

        late_event = create_event(
            spark,
            "IND",
            15,
            21
        )

        apply_member_events(
            spark,
            late_event,
            DEMO_CURRENT,
            DEMO_COUNTRIES
        )

        show_state(
            spark,
            "Older Indian event arrived late"
        )

        validate_gold_tables(
            spark,
            DEMO_CURRENT,
            DEMO_COUNTRIES
        )

        current = (
            spark.table(DEMO_CURRENT)
            .first()
        )

        assert (
            current["country_code"]
            == "AUS"
        )

        assert spark.table(
            DEMO_COUNTRIES["IND"]
        ).count() == 0

        assert spark.table(
            DEMO_COUNTRIES["AUS"]
        ).count() == 1

        print(
            "\nMigration demonstration passed!"
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()