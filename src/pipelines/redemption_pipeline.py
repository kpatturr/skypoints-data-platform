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

from src.pipelines.silver_pipeline import (
    get_validation_counts
)

from src.redemption.redemption_transformations import (
    flatten_redemptions,
    validate_redemptions
)


PIPELINE_NAME = "redemption_validation"


def load_valid_redemptions(
    spark,
    df,
    batch_id
):

    target_columns = spark.table(
        "silver.redemptions"
    ).columns

    valid_df = (

        df.filter(
            F.size("error_codes") == 0
        )

        .select(*target_columns)
    )

    write_to_delta(

        valid_df,

        "silver.redemptions",

        batch_id
    )


def load_redemption_quarantine(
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

            F.lit("REDEMPTION")
            .alias("record_type"),

            F.to_json(
                F.struct(

                    F.col("raw_payload")
                    .alias("source_payload"),

                    F.col("_position")
                    .alias("transaction_index")
                ),
                {"ignoreNullFields": "false"}
            ).alias("raw_payload"),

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

def process_redemption_batch(
    spark,
    batch_id,
    as_of_date
):

    started_at = datetime.now(
        timezone.utc
    )

    validated = None
    counts = {}

    write_audit(

        spark,
        batch_id,
        PIPELINE_NAME,
        started_at,
        "RUNNING",
        as_of_date
    )

    try:

        flattened = flatten_redemptions(

            spark,
            batch_id,
            as_of_date
        )

        validated = (

            validate_redemptions(

                spark,
                flattened,
                batch_id,
                as_of_date

            ).cache()
        )

        counts = get_validation_counts(
            validated
        )

        if counts["rows_accepted"] > 0:

            load_valid_redemptions(

                spark,
                validated,
                batch_id
            )

        if counts["rows_rejected"] > 0:

            load_redemption_quarantine(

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
            f"Redemption batch completed: "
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
                f"Audit failed: "
                f"{audit_error}"
            )

        raise

    finally:

        if validated is not None:

            validated.unpersist()


def run_redemption_pipeline(
    spark,
    as_of_date
):

    pending = get_pending_batches(

        spark,

        "bronze.redemptions_raw",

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

        process_redemption_batch(

            spark,

            batch["batch_id"],

            batch_date
        )