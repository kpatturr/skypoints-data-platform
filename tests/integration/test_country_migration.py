from scripts.demo_country_migration import (
    create_demo_tables,
    create_event,
    DEMO_CURRENT,
    DEMO_COUNTRIES
)

from src.pipelines.gold_pipeline import (
    apply_member_events,
    validate_gold_tables
)


def test_country_migration(spark):

    create_demo_tables(spark)

    # Initial Indian member.
    initial = create_event(
        spark, "IND", 10, 10
    )

    apply_member_events(
        spark,
        initial,
        DEMO_CURRENT,
        DEMO_COUNTRIES
    )

    assert spark.table(
        DEMO_COUNTRIES["IND"]
    ).count() == 1

    assert spark.table(
        DEMO_COUNTRIES["AUS"]
    ).count() == 0

    # Member moves to Australia.
    migration = create_event(
        spark, "AUS", 20, 20
    )

    apply_member_events(
        spark,
        migration,
        DEMO_CURRENT,
        DEMO_COUNTRIES
    )

    assert spark.table(
        DEMO_COUNTRIES["IND"]
    ).count() == 0

    assert spark.table(
        DEMO_COUNTRIES["AUS"]
    ).count() == 1

    # An older Indian update arrives late.
    late_event = create_event(
        spark, "IND", 15, 21
    )

    apply_member_events(
        spark,
        late_event,
        DEMO_CURRENT,
        DEMO_COUNTRIES
    )

    current = spark.table(DEMO_CURRENT)

    assert current.count() == 1
    assert current.first()["country_code"] == "AUS"

    assert spark.table(
        DEMO_COUNTRIES["IND"]
    ).count() == 0

    assert spark.table(
        DEMO_COUNTRIES["AUS"]
    ).count() == 1

    validate_gold_tables(
        spark,
        DEMO_CURRENT,
        DEMO_COUNTRIES
    )