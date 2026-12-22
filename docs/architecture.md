# Architecture and Scalability

## 1. Architecture Overview

SkyPoints follows a Medallion Architecture consisting
of Bronze, Silver and Gold layers, supported by
operational audit and quarantine tables.

Each layer has a clearly defined responsibility,
allowing ingestion, transformation, validation and
consumption to evolve independently.

## 2. Why PySpark and Delta Lake?

PySpark was chosen because it provides distributed
processing capabilities while supporting both
structured and semi-structured data.

Delta Lake was selected because it provides:

- ACID transactions at the table level.
- Schema enforcement.
- Transaction history.
- Incremental MERGE operations.
- Support for reliable batch processing.
- Compatibility with distributed Spark environments.

The local implementation avoids the need for a paid
cloud platform while retaining architecture patterns
applicable to managed Spark environments.

## 3. Design Decisions

### Configuration-Driven Ingestion

Source-specific mappings and date formats are
maintained in configuration rather than embedding
country-specific logic throughout the application.

This improves maintainability and simplifies the
onboarding of additional source systems.

### Raw Data Preservation

Bronze records preserve source payloads and ingestion
metadata.

This enables traceability, investigation and replay
without losing the original source information.

### Member Identity Resolution

Member IDs in the supplied files are not sufficient
to establish global identity.

Records use a namespaced source-local key unless
a trusted global identifier is available.

Cross-country migration requires a reliable global
identifier and source update timestamp.

### Latest Record Wins

Source update timestamps are used to determine
the latest global member profile.

Older updates are prevented from overwriting newer
profiles.

When a member changes country, the Gold layer is
reconciled against the authoritative current profile.

### Idempotency

Batch identifiers incorporate source and file
information, including a content fingerprint.

This allows repeated ingestion of the same file
version to be identified.

Delta transactional writes, batch auditing and
incremental processing support safe replay.

### Data Quality

Invalid records are quarantined rather than silently
discarded.

Validation warnings distinguish recoverable data
issues from errors that prevent reliable processing.

## 4. Production-Scale Architecture

The local implementation can be extended using:

- Cloud object storage such as ADLS or Amazon S3.
- Distributed Spark clusters.
- A managed scheduling and orchestration platform.
- Delta Lake tables on shared storage.
- Centralised monitoring and alerting.
- A governed data catalog.

The processing logic remains conceptually similar,
while infrastructure and operational controls
are adapted to the workload.

## 5. Scaling to Billions of Records

### Distributed Ingestion

Ingest independent files or suitably sized data
partitions in parallel.

Use manifests or immutable object versions to track
incoming files instead of hashing all source files
on a single driver.

Large JSON feeds should use independently
processable records rather than a single huge
JSON document.

### Incremental Processing

Process newly arrived batches and affected member
identities instead of rebuilding the entire dataset.

Use incremental MERGE operations for current member
profiles and country-specific outputs.

### Storage Optimisation

Choose partitioning and clustering strategies based
on actual data volume and query patterns.

Avoid high-cardinality partition keys such as
individual member identifiers.

Regularly compact small files and manage retention
according to business requirements.

### Spark Optimisation

- Prefer built-in Spark SQL functions.
- Avoid unnecessary Python UDFs.
- Avoid collecting large datasets on the driver.
- Tune shuffle partitions based on workload.
- Monitor data skew and large joins.
- Evaluate adaptive query execution.
- Reuse cached datasets only where beneficial.

### Reconciliation

The local solution performs reconciliation checks
to validate consistency between the current member
and country-specific target tables.

For large datasets, affected-key reconciliation
can run incrementally, with periodic full
reconciliation for additional assurance.

## 6. Reliability and Failure Recovery

Batch audit information provides visibility into
processing status.

Failed batches can be investigated and retried.

Delta transactions protect individual table writes.
However, writes across multiple tables are not a
single atomic transaction.

A production implementation should coordinate
publication, checkpoints, retries and reconciliation
to avoid exposing partially updated datasets.

## 7. Monitoring

Production monitoring should include:

- Input and output record counts.
- Processing duration.
- Batch failures and retries.
- Quarantine counts and error categories.
- Duplicate record rates.
- Data freshness.
- Cross-country consistency.
- Unmatched redemption transactions.

Alert thresholds should be defined according to
business requirements and historical data quality.

## 8. Security and Governance

A production deployment should include:

- Role-based access control.
- Encryption at rest and in transit.
- Restricted access to personally identifiable data.
- Data retention and deletion policies.
- Audit logging and data lineage.
- Secure management of credentials.

## 9. Known Limitations

- The implementation runs locally for demonstration.
- Throughput at billions of records per day has not
  been benchmarked.
- Source files lack reliable global identifiers and
  update timestamps for demonstrating actual migration.
- Derived age and stale-member values represent a
  processing reference date and require periodic refresh.
- Redemption joins use current member profiles rather
  than historical point-in-time membership information.

These limitations are documented intentionally to
distinguish demonstrated behaviour from proposed
production capabilities.