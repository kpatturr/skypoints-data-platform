# Source Data Assumptions

## Source Files

Three member profile CSV files are supplied: AUS.csv, IND.csv and USA.csv. The redemption JSON is reproduced from the assessment document.

Original source data is preserved without modification.

## Schema Standardisation

Each CSV contains different column names and date formats. Source-specific mappings will transform these into a common schema.

Country codes are derived from the source filename when unavailable in the records.

## Member Identity

Member IDs overlap across countries but contain different member names. These identifiers are provisionally treated as source-local IDs until a verified global member identity is available.

Member names are not considered unique identifiers.

## Latest Record Wins

The supplied datasets do not contain a reliable member update timestamp.

Timestamped synthetic test fixtures with global member identities will demonstrate country migration and latest-record-wins behaviour.

Last flight dates are not considered profile update timestamps.

## Date Handling

Source-specific date formats will be standardised. USA numeric dates are provisionally interpreted as MMDDYYYY, restoring missing leading zeros.

Invalid mandatory dates will be quarantined.

Missing dates of birth will result in NULL ages. Missing last flight dates will result in NULL stale member flags.

## Redemption Feed

The supplied redemption member ID does not match the available CSV member IDs. Unmatched transactions will be preserved and flagged for reconciliation.

## Scalability

The local implementation demonstrates scalable Spark transformations and incremental Delta Lake operations. Production throughput of billions of records per day requires distributed infrastructure and further performance testing.

## Additional Implementation Boundaries

The supplied CSV files are used as the primary
input contract rather than the illustrative
pipe-delimited layout in the assessment document.

Member names are not treated as unique keys because
the supplied data contains repeated names.

Country migration is demonstrated using synthetic
staging records with trusted global member IDs and
source update timestamps.

When upstream systems provide these fields,
their column mappings must be added to
config/sources.yaml.

Repeated redemption transaction identifiers are
rejected under the current ingestion contract.
Transaction status updates would require an
explicit update and ordering policy.

Bronze preserves parsed CSV field values as JSON.
Byte-for-byte source file archival would be handled
by immutable landing storage in production.