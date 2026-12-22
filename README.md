# NYC Mobility Data Platform

An end-to-end data engineering project designed to ingest,
validate, transform, and analyze New York City taxi trip data
using modern data engineering technologies.

## Project Objective

Build a scalable, reliable, and automated data platform that
transforms raw transportation datasets into analytics-ready
data for mobility and business insights.

## Planned Architecture

```mermaid
flowchart TD
    A[NYC TLC Data] --> B[Python Ingestion]
    B --> C[AWS S3 - Bronze]
    C --> D[PySpark Transformations]
    D --> E[Silver Layer]
    E --> F[Snowflake]
    F --> G[dbt - Gold Layer]
    G --> H[Analytics Dashboard]
    I[Apache Airflow] -. Orchestration .-> B
    I -. Orchestration .-> D
    I -. Orchestration .-> G
```

## Current Implementation

- Configuration-driven data ingestion using YAML
- Parameterized monthly dataset ingestion
- Memory-efficient streaming downloads
- Automatic retries with exponential backoff
- Atomic file replacement
- Required column validation
- SHA-256 file fingerprinting
- Idempotent sequential ingestion
- Structured audit logging
- Source data profiling
- Automated testing using pytest
- Code formatting and linting using Ruff
- Dependency management using uv

## Datasets

Source: NYC Taxi and Limousine Commission (TLC)

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

| Dataset | Records |
|---|---:|
| January 2024 Yellow Taxi | 2,964,624 |
| February 2024 Yellow Taxi | 3,007,526 |
| Total Taxi Records | 5,972,150 |
| Taxi Zone Reference Data | 265 |

## Data Quality Findings

Initial profiling of January 2024 identified:

| Data Quality Issue | Affected Records |
|---|---:|
| Missing passenger count | 140,162 |
| Zero trip distance | 60,371 |
| Negative fares | 37,448 |
| Zero passengers | 31,465 |
| Non-positive trip duration | 870 |
| Out-of-month pickup timestamps | 18 |
| Exact duplicate records | 0 |

These findings will inform transformation and quarantine
policies in the Silver layer.

## Technology Stack

### Implemented

- Python 3.11
- Pandas
- PyArrow
- Requests
- YAML
- Pytest
- Ruff
- uv
- Git and GitHub

### Planned

- AWS S3
- Apache Spark / PySpark
- Snowflake
- dbt
- Apache Airflow
- Docker
- GitHub Actions
- Analytics Dashboard

## Repository Structure

```text
nyc-mobility-data-platform/
├── configs/
│   └── sources.yaml
├── notebooks/
│   └── explore_data.py
├── src/
│   └── ingestion/
│       └── ingest.py
├── tests/
│   └── test_ingestion.py
├── .gitignore
├── .python-version
├── pyproject.toml
├── uv.lock
└── README.md
```

## Getting Started

### Clone the repository

```bash
git clone https://github.com/abinanth12/nyc-mobility-data-platform.git
cd nyc-mobility-data-platform
```

### Install dependencies

```bash
uv sync
```

### Run ingestion

```bash
uv run python -m src.ingestion.ingest --year 2024 --month 1
```

### Ingest another monthly partition

```bash
uv run python -m src.ingestion.ingest --year 2024 --month 2
```

### Run data profiling

```bash
uv run python notebooks/explore_data.py
```

### Run automated tests

```bash
uv run python -m pytest tests/ -v
```

### Run code quality checks

```bash
uv run ruff check src/ingestion tests/
```

## Testing

The initial ingestion test suite contains eight passing tests
covering:

- SHA-256 checksum calculation
- CSV validation
- Parquet validation
- Missing required columns
- Empty datasets
- Unsupported file formats
- Audit logging
- Existing file reuse

## Project Roadmap

- [x] Project environment setup
- [x] Source data collection
- [x] Data profiling
- [x] Initial data quality policies
- [x] Automated ingestion pipeline
- [x] Initial automated testing
- [ ] AWS S3 Bronze layer
- [ ] PySpark Silver layer
- [ ] Weather API integration
- [ ] Snowflake data warehouse
- [ ] dbt Gold layer
- [ ] Airflow orchestration
- [ ] Analytics dashboard
- [ ] CI/CD and monitoring

## Project Status

Active development. The local ingestion pipeline and initial
automated test suite are implemented. Cloud storage,
distributed transformations, warehousing, and orchestration
are planned for subsequent phases.
## Bronze Layer - S3-Compatible Object Storage

The platform uses MinIO as a local S3-compatible object storage
service, running inside Docker. This enables cloud-style data
engineering workflows without requiring paid AWS infrastructure.

### Features

- Automated bucket initialization
- S3-compatible storage using Boto3
- Year/month-based data partitioning
- SHA-256 checksum-based duplicate detection
- Idempotent object uploads
- Modified file detection and replacement
- Storage-level audit logging
- Persistent Docker volumes
- Environment-based credential management

### Storage Architecture

- `nyc-mobility-bronze`: Raw source data
- `nyc-mobility-silver`: Cleaned and validated data (planned)
- `nyc-mobility-gold`: Business-ready analytical datasets (planned)

### Local Infrastructure

- Docker Desktop with WSL2
- MinIO Object Storage
- S3 API: http://localhost:9000
- MinIO Console: http://localhost:19001

### Testing

The project currently includes 14 passing unit tests covering
ingestion, validation, checksum generation, audit logging,
object key generation, S3 uploads, and idempotency.

AWS interactions are mocked using Moto for unit testing.
Local integration testing is performed using MinIO.

### Silver Layer — Data Transformation and Quality

The Silver layer transforms raw Bronze data into standardized,
validated, analytics-ready Parquet datasets using DuckDB.

#### Key Features

- Configuration-driven data quality rules using YAML.
- Monthly partition-based processing.
- Standardized column naming and derived trip metrics.
- Three-level record classification: CLEAN, WARNING, and REJECTED.
- Quarantine storage for rejected records with rejection reasons.
- Warning flags retained for downstream analytical decisions.
- ZSTD-compressed Parquet output.
- Repeatable partition processing without duplicate output records.
- Input and output record-count reconciliation.
- Structured JSONL audit logging for successful and failed executions.
- Execution identifiers, processing duration, and quality rule version tracking.

#### Data Quality Rules

Rejection rules identify records with invalid timestamps, durations,
distances, excessive speeds, missing locations, and pickup dates
outside the source partition.

Warning rules identify potentially problematic fares, total amounts,
zero-distance trips, and invalid or missing passenger counts.

Quality thresholds are configurable in:

`configs/quality_rules.yaml`

#### Silver Storage Structure

```text
nyc-mobility-silver/
├── yellow_taxi/
│   └── year=2024/
│       ├── month=01/trips.parquet
│       └── month=02/trips.parquet
└── quarantine/
    └── yellow_taxi/
        └── year=2024/
            ├── month=01/rejected_trips.parquet
            └── month=02/rejected_trips.parquet
```

#### Running the Transformation

```bash
uv run python -m src.transformation.bronze_to_silver --year 2024 --month 1

uv run python -m src.transformation.bronze_to_silver --year 2024 --month 2
```

#### Data Processing Results

NYC Yellow Taxi data for January and February 2024:

| Metric | January | February | Total |
|---|---:|---:|---:|
| Input records | 2,964,624 | 3,007,526 | 5,972,150 |
| Accepted records | 2,960,704 | 3,003,855 | 5,964,559 |
| Clean records | 2,721,196 | 2,717,233 | 5,438,429 |
| Accepted with warnings | 239,508 | 286,622 | 526,130 |
| Rejected records | 3,920 | 3,671 | 7,591 |
| Rejection rate | 0.1322% | 0.1221% | 0.1271% |

Both monthly partitions successfully passed input and output
record-count reconciliation.

#### Audit Logging

Transformation execution metadata is recorded in:

`logs/transformation_audit.jsonl`

Audit records include execution status, source and destination paths,
record counts, quality metrics, reconciliation results, processing
duration, and error details.

#### Automated Testing

The project currently contains 45 passing automated tests.

| Test Category | Tests |
|---|---:|
| Ingestion | 8 |
| S3 storage | 6 |
| Data quality rules | 19 |
| Audit logging | 5 |
| Bronze-to-Silver transformation | 7 |
| Total | 45 |

Run the complete test suite:

```bash
uv run pytest -v
```

Run static code analysis:

```bash
uv run ruff check .
```

All 45 tests and Ruff checks passed during local development.

### Current Progress

- [x] Project initialization
- [x] Source data exploration
- [x] Configuration-driven ingestion
- [x] Data validation and audit logging
- [x] Docker-based local infrastructure
- [x] Bronze layer integration
- [x] Ingestion and storage unit testing
- [x] Silver layer transformation
- [x] Data quality framework
- [x] Rejected record quarantine
- [x] Transformation audit logging
- [x] Record-count reconciliation
- [x] Silver layer automated testing
- [ ] Gold layer analytical models
- [ ] Pipeline orchestration
- [ ] Analytics dashboard
