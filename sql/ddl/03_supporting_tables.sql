CREATE TABLE IF NOT EXISTS silver.redemptions (
    txn_id STRING NOT NULL,
    global_member_id STRING NOT NULL,
    txn_date DATE NOT NULL,
    feed_date DATE NOT NULL,
    partner STRING,
    miles_redeemed BIGINT NOT NULL,
    status STRING,

    source_system STRING NOT NULL,
    source_file STRING NOT NULL,
    batch_id STRING NOT NULL,
    record_hash STRING NOT NULL,
    ingested_at TIMESTAMP NOT NULL,

    warnings ARRAY<STRING>
)
USING DELTA
LOCATION '{lake_root}/silver/redemptions';


CREATE TABLE IF NOT EXISTS ops.quarantine (
    batch_id STRING NOT NULL,
    source_system STRING NOT NULL,
    source_file STRING NOT NULL,
    record_type STRING NOT NULL,
    raw_payload STRING,
    record_hash STRING,

    error_codes ARRAY<STRING>,

    ingested_at TIMESTAMP NOT NULL,
    rejected_at TIMESTAMP NOT NULL
)
USING DELTA
LOCATION '{lake_root}/ops/quarantine';


CREATE TABLE IF NOT EXISTS ops.batch_audit (
    batch_id STRING NOT NULL,
    pipeline_name STRING NOT NULL,

    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    status STRING NOT NULL,

    rows_read BIGINT,
    rows_accepted BIGINT,
    rows_rejected BIGINT,
    rows_with_warnings BIGINT,

    message STRING
)
USING DELTA
LOCATION '{lake_root}/ops/batch_audit';