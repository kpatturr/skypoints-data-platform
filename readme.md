# SkyPoints Data Platform

An end-to-end airline loyalty data engineering pipeline
built using Python, PySpark, Spark SQL and Delta Lake.

Developed as part of the Incubyte Data Craftsperson
technical assessment.

## Overview

The platform consolidates member profile data from
multiple countries and processes semi-structured
loyalty redemption transactions.

The solution follows a Medallion Architecture to
provide data traceability, quality, consistency and
reliable incremental processing.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Application development |
| PySpark 4.1.1 | Distributed data processing |
| Delta Lake 4.3.1 | Transactional data storage |
| Spark SQL | DDL and analytical queries |
| Java 21 | Spark runtime |
| PyYAML | Source configuration |
| Pytest | Automated testing |
| GitHub Actions | Continuous integration |

## Architecture

```mermaid
flowchart TD
    A[Country Member Files] --> B[Bronze Members]
    C[Redemption JSON] --> D[Bronze Redemptions]

    B --> E[Silver Member Staging]
    E --> F[Current Member Profiles]

    F --> G[India]
    F --> H[USA]
    F --> I[Australia]
    F --> J[Canada]
    F --> K[Philippines]

    D --> L[Silver Redemptions]
    L --> M[Member Redemption Analysis]
    F --> M

    E --> N[Quarantine]
    L --> N

    E --> O[Batch Audit]
    F --> O
    L --> O
```

## Key Features

- Configuration-driven ingestion of heterogeneous
  country-specific files.
- Raw data preservation for auditing and replay.
- Standardisation of country codes and date formats.
- Age calculation using an explicit reference date.
- Stale member identification based on a 90-day threshold.
- Data quality validation and quarantine.
- Member identity resolution.
- Latest-record-wins processing.
- Country migration handling.
- Incremental Delta Lake MERGE operations.
- Nested JSON parsing and transaction flattening.
- Batch tracking and duplicate ingestion prevention.
- Automated unit and integration testing.
- Continuous integration through GitHub Actions.

## Data Layers

### Bronze

Preserves source records with ingestion metadata,
source identifiers and batch information.

Tables:

- bronze.members_raw
- bronze.redemptions_raw

### Silver

Standardises, validates and transforms raw data into
structured records.

Tables:

- silver.members_staging
- silver.members_current
- silver.redemptions

### Gold

Provides current member profiles separated by country.

Tables:

- gold.members_india
- gold.members_usa
- gold.members_australia
- gold.members_canada
- gold.members_philippines

### Operational Tables

- ops.quarantine
- ops.batch_audit

## Project Structure

```text
skypoints-data-platform/
├── .github/workflows/
├── config/
├── data/
├── docs/
├── scripts/
├── sql/
│   ├── ddl/
│   └── queries/
├── src/
│   ├── ingestion/
│   ├── transformations/
│   ├── validation/
│   ├── pipelines/
│   ├── redemption/
│   └── utils/
├── tests/
│   ├── fixtures/
│   ├── unit/
│   └── integration/
├── check_setup.py
├── main.py
├── requirements.txt
└── README.md
```

## Prerequisites

- Python 3.11
- Java JDK 21
- Git
- Internet access for initial dependency resolution

For native Windows execution, Hadoop-compatible
native utilities may also be required.

Before proceeding, make sure your `HADOOP_HOME` and
Hadoop `bin` directory are added permanently to your
Windows user environment variables.

## Installation

Clone the repository and navigate to its root.

### Windows

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### Linux

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Verify the Spark and Delta Lake environment:

```bash
python check_setup.py
```

## Input Data

Place the supplied assessment files in the
following directories:

```text
data/raw/
├── members/
│   ├── AUS.csv
│   ├── IND.csv
│   └── USA.csv
└── redemptions/
    └── redemptions.json
```

The assessment document contains a sample redemption
JSON payload. This example can be used as the local
redemption input because a separate JSON file was
not supplied.

Original assessment input files and generated Delta
Lake data are excluded from version control.

Synthetic test fixtures are included in the repository
to support reproducible execution without access to
the original assessment files.

## Running the Pipeline

Run the complete ETL pipeline:

```bash
python main.py --as-of 2026-12-21
```

The reference date makes age and stale-member
calculations reproducible.

The pipeline performs:

1. Table creation.
2. Bronze ingestion.
3. Silver member transformations.
4. Data quality validation.
5. Current member profile processing.
6. Country-specific Gold table loading.
7. Gold table reconciliation.
8. Redemption processing.

## Running with Synthetic Data

A demonstration can be executed using the included
synthetic fixtures and an isolated lake directory.

### Windows PowerShell

```powershell
$env:SKYPOINTS_RAW_ROOT = (Resolve-Path tests/fixtures).Path
$env:SKYPOINTS_LAKE_ROOT = Join-Path (Get-Location).Path "data/lake/synthetic_run"

python main.py --as-of 2026-12-21

Remove-Item Env:SKYPOINTS_RAW_ROOT
Remove-Item Env:SKYPOINTS_LAKE_ROOT
```

### Linux

```bash
SKYPOINTS_RAW_ROOT="$PWD/tests/fixtures" \
SKYPOINTS_LAKE_ROOT="$PWD/data/lake/synthetic_run" \
python main.py --as-of 2026-12-21
```

## Country Migration Demonstration

```bash
python -m scripts.demo_country_migration
```

This demonstration uses synthetic member records
to verify that:

- A member can move from one country to another.
- The previous country record is removed.
- The latest valid record determines the current country.
- A late-arriving older update cannot overwrite a
  more recent member profile.

## Data Quality

The pipeline applies validation rules including:

- Mandatory field checks.
- Invalid date detection.
- Duplicate membership event detection.
- Country code validation.
- Future date checks.
- Invalid redemption mileage checks.
- Duplicate transaction detection.
- Current member key uniqueness.
- Cross-country membership reconciliation.

Invalid records are retained in the quarantine table
with validation details.

Missing optional fields and unmatched redemption
records are handled through warnings where appropriate.

## Member Identity

The supplied country files contain overlapping
member identifiers associated with different people.

Therefore, source-local member identifiers are
namespaced to avoid incorrectly merging individuals.

A trusted global member identifier is used for
cross-country identity resolution when available.

The country migration demonstration uses synthetic
global identifiers and source update timestamps to
validate this business rule.

## Redemption Transactions

Nested redemption transactions are parsed into a
flattened Silver table containing individual
transaction records.

Transactions can be joined to current member profiles
using the resolved member identity.

A left join preserves unmatched redemption records
for investigation instead of silently dropping them.

The provided SQL query is available at:

`sql/queries/redemptions_with_members.sql`

## Automated Testing

Run unit tests:

```bash
python -m pytest tests/unit -v
```

Run integration tests:

```bash
python -m pytest tests/integration -v
```

Run all tests:

```bash
python -m pytest tests -v
```

Tests use isolated temporary storage and synthetic data.

GitHub Actions automatically executes the test suite
when changes are pushed or pull requests are created.

## Design Documentation

- [Architecture and scalability](docs/architecture.md)
- [Assumptions and design decisions](docs/assumptions.md)
- [AI-assisted development](docs/ai_usage.md)

## Scope and Limitations

The current implementation is a reproducible local
reference solution.

It demonstrates distributed processing patterns,
transactional storage and incremental data processing,
but has not been load-tested at billions of records
per day.

Production deployment considerations are documented
in the architecture documentation.

## Author

Krishna

Data Engineering | Python | PySpark | Delta Lake