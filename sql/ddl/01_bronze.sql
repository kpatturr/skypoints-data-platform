CREATE TABLE IF NOT EXISTS bronze.members_raw (
    batch_id STRING NOT NULL,
    source_system STRING NOT NULL,
    source_file STRING NOT NULL,
    source_country STRING,
    raw_payload STRING NOT NULL,
    record_hash STRING NOT NULL,
    ingested_at TIMESTAMP NOT NULL
)
USING DELTA
LOCATION '{lake_root}/bronze/members_raw';


CREATE TABLE IF NOT EXISTS bronze.redemptions_raw (
    batch_id STRING NOT NULL,
    source_system STRING NOT NULL,
    source_file STRING NOT NULL,
    raw_payload STRING NOT NULL,
    record_hash STRING NOT NULL,
    ingested_at TIMESTAMP NOT NULL
)
USING DELTA
LOCATION '{lake_root}/bronze/redemptions_raw';