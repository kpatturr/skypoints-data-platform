from datetime import datetime, timezone
from functools import reduce

from delta.tables import DeltaTable

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.audit import (
    get_pending_batches,
    write_audit
)


PIPELINE_NAME = "gold_member_routing"

CURRENT_TABLE = "silver.members_current"

COUNTRY_TABLES = {
    "AUS": "gold.members_australia",
    "IND": "gold.members_india",
    "USA": "gold.members_usa",
    "CAN": "gold.members_canada",
    "PHL": "gold.members_philippines"
}

def select_latest_members(df):

    window = (

        Window.partitionBy(
            "member_key"
        )

        .orderBy(

            F.col("source_updated_at")
            .desc_nulls_last(),

            F.col("ingested_at")
            .desc(),

            F.col("batch_id")
            .desc(),

            F.col("record_hash")
            .desc()
        )
    )

    return (
        df.withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(
            F.col("_row_number") == 1
        )
        .drop("_row_number")
    )

def check_timestamp_conflicts(
    spark,
    incoming,
    current_table
):

    current = spark.table(
        current_table
    )

    conflicts = (

        incoming.alias("s")

        .join(
            current.alias("t"),
            F.col("s.member_key")
            == F.col("t.member_key")
        )

        .filter(

            F.col("s.source_updated_at")
            .isNotNull()

            & (
                F.col("s.source_updated_at")
                == F.col("t.source_updated_at")
            )

            & (

                (
                    F.col("s.record_hash")
                    != F.col("t.record_hash")
                )

                | (

                    F.col("s.country_code")
                    != F.col("t.country_code")
                )
            )
        )
    )

    if conflicts.limit(1).count():

        raise ValueError(
            "Conflicting member events "
            "share the same update timestamp."
        )

def merge_current_members(
    spark,
    incoming,
    current_table
):

    latest = select_latest_members(
        incoming
    )

    check_timestamp_conflicts(
        spark,
        latest,
        current_table
    )

    target = DeltaTable.forName(
        spark,
        current_table
    )

    newer_record_condition = """
        (
            s.source_updated_at IS NOT NULL
            AND (
                t.source_updated_at IS NULL
                OR s.source_updated_at >
                    t.source_updated_at
            )
        )
        OR
        (
            s.source_updated_at IS NULL
            AND t.source_updated_at IS NULL
            AND (
                s.ingested_at > t.ingested_at
                OR (
                    s.ingested_at = t.ingested_at
                    AND (
                        s.batch_id > t.batch_id
                        OR (
                            s.batch_id = t.batch_id
                            AND s.record_hash >
                                t.record_hash
                        )
                    )
                )
            )
        )
    """

    (
        target.alias("t")

        .merge(
            latest.alias("s"),
            "t.member_key = s.member_key"
        )

        .whenMatchedUpdateAll(
            condition=
                newer_record_condition
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

def sync_country_tables(
    spark,
    affected_members,
    country_tables
):

    for country, table_name in (
        country_tables.items()
    ):

        target = DeltaTable.forName(
            spark,
            table_name
        )

        matching_country = (
            f"s.country_code = '{country}'"
        )

        changed_record = """
            NOT (
                t.batch_id <=> s.batch_id
                AND t.record_hash
                    <=> s.record_hash
                AND t.as_of_date
                    <=> s.as_of_date
            )
        """

        (
            target.alias("t")

            .merge(
                affected_members.alias("s"),
                "t.member_key = s.member_key"
            )

            .whenMatchedDelete(
                condition=(
                    f"s.country_code "
                    f"<> '{country}'"
                )
            )

            .whenMatchedUpdateAll(
                condition=(
                    f"({matching_country}) "
                    f"AND ({changed_record})"
                )
            )

            .whenNotMatchedInsertAll(
                condition=matching_country
            )

            .execute()
        )    

def apply_member_events(
    spark,
    incoming,
    current_table=CURRENT_TABLE,
    country_tables=None
):

    if country_tables is None:

        country_tables = COUNTRY_TABLES

    merge_current_members(
        spark,
        incoming,
        current_table
    )

    affected_keys = (

        incoming.select(
            "member_key"
        )

        .distinct()
    )

    affected_members = (

        spark.table(current_table)

        .join(
            affected_keys,
            "member_key",
            "inner"
        )

        .cache()
    )

    try:

        affected_members.count()

        sync_country_tables(
            spark,
            affected_members,
            country_tables
        )

    finally:

        affected_members.unpersist()

def validate_gold_tables(
    spark,
    current_table=CURRENT_TABLE,
    country_tables=None
):

    if country_tables is None:

        country_tables = COUNTRY_TABLES

    columns = [
        "member_key",
        "country_code",
        "batch_id",
        "record_hash",
        "as_of_date"
    ]

    current = (
        spark.table(current_table)
        .select(*columns)
    )

    frames = []

    for country, table_name in (
        country_tables.items()
    ):

        frame = spark.table(
            table_name
        )

        invalid_country = frame.filter(
            F.col("country_code")
            != country
        )

        if invalid_country.limit(1).count():

            raise ValueError(
                f"Invalid country in "
                f"{table_name}"
            )

        frames.append(
            frame.select(*columns)
        )

    gold = reduce(
        lambda left, right:
            left.unionByName(right),
        frames
    )

    duplicates = (

        current.groupBy("member_key")

        .count()

        .filter(
            F.col("count") > 1
        )
    )

    if duplicates.limit(1).count():

        raise ValueError(
            "Duplicate current member keys"
        )

    if current.exceptAll(
        gold
    ).limit(1).count():

        raise ValueError(
            "Missing or outdated Gold records"
        )

    if gold.exceptAll(
        current
    ).limit(1).count():

        raise ValueError(
            "Unexpected or duplicate Gold records"
        )

    print(
        "Gold table consistency verified."
    )

def run_gold_pipeline(
    spark,
    as_of_date
):

    pending = get_pending_batches(
        spark,
        "silver.members_staging",
        PIPELINE_NAME
    )

    completed_validation = (

        spark.table("ops.batch_audit")

        .filter(

            (
                F.col("pipeline_name")
                == "member_validation"
            )

            & (
                F.col("status")
                == "COMPLETED"
            )
        )

        .select("batch_id")
        .distinct()
    )

    pending = pending.join(
        completed_validation,
        "batch_id",
        "inner"
    )

    for batch in pending.toLocalIterator():

        batch_id = batch["batch_id"]

        started_at = datetime.now(
            timezone.utc
        )

        write_audit(
            spark,
            batch_id,
            PIPELINE_NAME,
            started_at,
            "RUNNING",
            as_of_date
        )

        incoming = (

            spark.table(
                "silver.members_staging"
            )

            .filter(
                F.col("batch_id")
                == batch_id
            )
        )

        try:

            counts = incoming.agg(

                F.count("*")
                .alias("rows_read"),

                F.count(
                    F.when(
                        F.size("warnings") > 0,
                        1
                    )
                ).alias("rows_with_warnings")

            ).first().asDict()

            counts["rows_accepted"] = (
                counts["rows_read"]
            )

            counts["rows_rejected"] = 0

            apply_member_events(
                spark,
                incoming
            )

            validate_gold_tables(spark)

            write_audit(
                spark,
                batch_id,
                PIPELINE_NAME,
                started_at,
                "COMPLETED",
                as_of_date,
                counts=counts
            )

            print(
                f"Gold batch completed: "
                f"{batch_id[:12]}"
            )

        except Exception as exc:

            try:

                write_audit(
                    spark,
                    batch_id,
                    PIPELINE_NAME,
                    started_at,
                    "FAILED",
                    as_of_date,
                    error=type(exc).__name__
                )

            except Exception as audit_error:

                print(
                    f"Audit failed: "
                    f"{audit_error}"
                )

            raise