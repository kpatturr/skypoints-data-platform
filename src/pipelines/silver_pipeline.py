import json

from datetime import (
    date,
    datetime,
    timezone
)

from pyspark.sql import functions as F

from src.utils.audit import (
    get_pending_batches,
    write_audit
)

from src.ingestion.bronze_ingestion import (
    write_to_delta
)

from src.transformations.member_transformations import (
    transform_members
)

from src.validation.member_validation import (
    validate_members
)


PIPELINE_NAME = "member_validation"


def get_validation_counts(df):

    valid = (
        F.size("error_codes") == 0
    )

    rejected = (
        F.size("error_codes") > 0
    )

    has_warnings = (
        F.size("warnings") > 0
    )

    return df.agg(

        F.count("*")
        .alias("rows_read"),

        F.count(
            F.when(valid, 1)
        ).alias("rows_accepted"),

        F.count(
            F.when(rejected, 1)
        ).alias("rows_rejected"),

        F.count(
            F.when(
                valid & has_warnings,
                1
            )
        ).alias("rows_with_warnings")

    ).first().asDict()


def load_valid_members(
    spark,
    df,
    batch_id
):

    target_columns = spark.table(
        "silver.members_staging"
    ).columns

    valid_df = (
        df.filter(
            F.size("error_codes") == 0
        )
        .select(*target_columns)
    )

    write_to_delta(
        valid_df,
        "silver.members_staging",
        batch_id
    )


def load_quarantine(
    df,
    batch_id
):

    rejected_df = (
        df.filter(
            F.size("error_codes") > 0
        )
        .select(

            "batch_id",
            "source_system",
            "source_file",

            F.lit("MEMBER")
            .alias("record_type"),

            "raw_payload",
            "record_hash",
            "error_codes",
            "ingested_at",

            F.current_timestamp()
            .alias("rejected_at")
        )
    )

    write_to_delta(
        rejected_df,
        "ops.quarantine",
        batch_id
    )

def process_batch(
    spark,
    batch_id,
    as_of_date
):

    started_at = datetime.now(
        timezone.utc
    )

    counts = {}
    validated = None

    write_audit(
        spark,
        batch_id,
        PIPELINE_NAME,
        started_at,
        "RUNNING",
        as_of_date
    )

    try:

        transformed = transform_members(
            spark,
            as_of_date,
            batch_id=batch_id
        )

        validated = (
            validate_members(transformed)
            .cache()
        )

        counts = get_validation_counts(
            validated
        )

        if counts["rows_accepted"] > 0:

            load_valid_members(
                spark,
                validated,
                batch_id
            )

        if counts["rows_rejected"] > 0:

            load_quarantine(
                validated,
                batch_id
            )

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
            f"Completed batch: "
            f"{batch_id[:12]}"
        )

        print(counts)

    except Exception as exc:

        try:

            write_audit(
                spark,
                batch_id,
                PIPELINE_NAME,
                started_at,
                "FAILED",
                as_of_date,
                counts=counts,
                error=type(exc).__name__
            )

        except Exception as audit_error:

            print(
                f"Audit failed: {audit_error}"
            )

        raise

    finally:

        if validated is not None:

            validated.unpersist()


def run_silver_pipeline(
    spark,
    as_of_date
):

    pending = get_pending_batches(
        spark,
        "bronze.members_raw",
        PIPELINE_NAME
    )

    for batch in pending.toLocalIterator():

        batch_date = as_of_date

        if batch["message"]:

            metadata = json.loads(
                batch["message"]
            )

            batch_date = date.fromisoformat(
                metadata["as_of_date"]
            )

        process_batch(
            spark,
            batch["batch_id"],
            batch_date
        )