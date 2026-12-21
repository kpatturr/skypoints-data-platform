import json

from datetime import datetime, timezone

from delta.tables import DeltaTable

from pyspark.sql import functions as F


AUDIT_SCHEMA = """
    batch_id STRING,
    pipeline_name STRING,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    status STRING,
    rows_read BIGINT,
    rows_accepted BIGINT,
    rows_rejected BIGINT,
    rows_with_warnings BIGINT,
    message STRING
"""


def get_pending_batches(
    spark,
    raw_table,
    pipeline_name
):

    batches = (
        spark.table(raw_table)
        .select("batch_id")
        .distinct()
    )

    audit = (
        spark.table("ops.batch_audit")
        .filter(
            F.col("pipeline_name")
            == pipeline_name
        )
        .select(
            "batch_id",
            "status",
            "message"
        )
    )

    return (
        batches.join(
            audit,
            "batch_id",
            "left"
        )
        .filter(
            F.col("status").isNull()
            | (
                F.col("status")
                != "COMPLETED"
            )
        )
    )


def write_audit(
    spark,
    batch_id,
    pipeline_name,
    started_at,
    status,
    as_of_date,
    counts=None,
    error=None
):

    counts = counts or {}

    finished_at = None

    if status in [
        "COMPLETED",
        "FAILED"
    ]:

        finished_at = datetime.now(
            timezone.utc
        )

    message = json.dumps({
        "as_of_date":
            as_of_date.isoformat(),
        "error": error
    })

    data = [(
        batch_id,
        pipeline_name,
        started_at,
        finished_at,
        status,
        counts.get("rows_read"),
        counts.get("rows_accepted"),
        counts.get("rows_rejected"),
        counts.get("rows_with_warnings"),
        message
    )]

    source = spark.createDataFrame(
        data,
        AUDIT_SCHEMA
    )

    target = DeltaTable.forName(
        spark,
        "ops.batch_audit"
    )

    (
        target.alias("t")
        .merge(
            source.alias("s"),
            """
            t.batch_id = s.batch_id
            AND t.pipeline_name =
                s.pipeline_name
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )