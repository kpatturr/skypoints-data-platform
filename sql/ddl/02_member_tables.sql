CREATE TABLE IF NOT EXISTS {table_name} (
    member_key STRING NOT NULL,
    member_id STRING NOT NULL,
    global_member_id STRING,

    member_name STRING NOT NULL,
    enrollment_date DATE NOT NULL,
    last_flight_date DATE,
    tier_code STRING,
    agent_name STRING,
    state STRING,
    country_code STRING NOT NULL,
    postal_code STRING,
    dob DATE,
    is_active BOOLEAN,
    member_type STRING,

    age INT,
    stale_member BOOLEAN,
    as_of_date DATE NOT NULL,

    source_updated_at TIMESTAMP,
    source_system STRING NOT NULL,
    source_file STRING NOT NULL,
    batch_id STRING NOT NULL,
    record_hash STRING NOT NULL,
    ingested_at TIMESTAMP NOT NULL,

    warnings ARRAY<STRING>
)
USING DELTA
LOCATION '{lake_root}/{table_path}';