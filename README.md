
# NYC Mobility Data Platform

An end-to-end data engineering platform that ingests, validates,
transforms, and models New York City taxi trip data using a
Bronze-Silver-Gold medallion architecture.

The platform processes approximately 6 million taxi trip records
and produces validated, analytics-ready datasets for transportation
demand, trip performance, payment behavior, and business insights.

## Project Highlights

| Metric | Result |
|---|---:|
| Raw taxi trip records | 5,972,150 |
| Accepted trip records | 5,964,559 |
| Clean trip records | 5,438,429 |
| Trips with quality warnings | 526,130 |
| Quarantined records | 7,591 |
| Gold dimensional models | 4 |
| Gold fact tables | 1 |
| Gold aggregate models | 5 |
| Validated aggregate partitions | 10 |
| Passing automated tests | 155 |

## Architecture

```mermaid
flowchart TD
    A[NYC TLC Source Data] --> B[Python Ingestion]
    B --> C[Bronze - MinIO]
    C --> D[DuckDB Transformation]
    D --> E[Data Quality Framework]
    E --> F[Silver - Accepted Trips]
    E --> Q[Quarantine - Rejected Trips]
    F --> G[Gold Fact Trips]
    F --> H[Gold Dimensions]
    C --> H
    G --> I[Gold Aggregate Models]
    H --> J[Analytics Consumption - Planned]
    I --> J
    K[Pipeline Orchestration - Planned] -.-> B
    K -.-> D
    K -.-> G
    K -.-> I
```

The current implementation uses local S3-compatible object storage
and DuckDB for SQL-based analytical transformations.

Cloud deployment, pipeline orchestration, and dashboard development
are planned for subsequent phases.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Pipeline development |
| DuckDB | SQL transformations and analytical processing |
| MinIO | S3-compatible object storage |
| Docker Compose | Local infrastructure |
| Boto3 | Object storage integration |
| Parquet | Columnar data storage |
| PyArrow | Parquet validation and data processing |
| Pandas | Data exploration and analysis |
| Requests | Source data ingestion |
| YAML | Pipeline configuration |
| python-dotenv | Environment-based credentials |
| pytest | Automated testing |
| Moto | Mocked S3 testing |
| Ruff | Static code analysis |
| uv | Dependency management |
| Git and GitHub | Version control |

## Data Sources

Source: [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

| Dataset | Records |
|---|---:|
| January 2024 Yellow Taxi Trips | 2,964,624 |
| February 2024 Yellow Taxi Trips | 3,007,526 |
| Total Taxi Trips | 5,972,150 |
| Taxi Zone Reference Data | 265 |

Monthly taxi trip datasets are stored in Parquet format.
Taxi zone reference data is provided in CSV format.

## Bronze Layer - Raw Data Ingestion

The Bronze layer preserves source datasets in their original format
using partitioned S3-compatible object storage.

### Features

- Configuration-driven ingestion using YAML.
- Parameterized monthly dataset processing.
- Memory-efficient streaming downloads.
- Automatic retries with exponential backoff.
- Atomic local file replacement.
- Required column and file format validation.
- SHA-256 file fingerprinting.
- Checksum-based duplicate detection.
- Idempotent sequential ingestion.
- Modified source file detection.
- Structured ingestion audit logging.
- Automated object storage initialization.

### Storage Structure

```text
nyc-mobility-bronze/
    yellow_taxi/
        year=2024/
            month=01/
                yellow_tripdata_2024-01.parquet
            month=02/
                yellow_tripdata_2024-02.parquet
    taxi_zones/
        taxi_zone_lookup.csv
```

## Silver Layer - Transformation and Data Quality

The Silver layer transforms raw source data into standardized,
validated, analytics-ready datasets using DuckDB.

### Features

- Standardized column names and data types.
- Configuration-driven data quality rules.
- Derived trip duration and speed metrics.
- Monthly partition-based processing.
- Three-level record classification.
- Rejected record quarantine.
- Warning reason preservation.
- ZSTD-compressed Parquet output.
- Input and output record-count reconciliation.
- Repeatable partition processing.
- Structured execution audit logging.

### Data Quality Classification

| Classification | Description |
|---|---|
| CLEAN | Records that satisfy all configured quality rules |
| WARNING | Accepted records with potential quality issues |
| REJECTED | Records that violate critical validation rules |

Rejection rules identify invalid timestamps, non-positive or excessive
durations, invalid distances, excessive speeds, missing locations,
and pickup timestamps outside the source partition.

Warning rules identify potentially problematic fares, total amounts,
zero-distance trips, and invalid or missing passenger counts.

Quality thresholds are configurable in:

`configs/quality_rules.yaml`

### Initial Data Profiling

January 2024 source data profiling identified the following issues:

| Data Quality Issue | Affected Records |
|---|---:|
| Missing passenger count | 140,162 |
| Zero trip distance | 60,371 |
| Negative fares | 37,448 |
| Zero passengers | 31,465 |
| Non-positive trip duration | 870 |
| Out-of-month pickup timestamps | 18 |
| Exact duplicate records | 0 |

These findings informed the Silver layer validation policies.

Individual records may contain multiple quality issues.

### Transformation Results

| Metric | January | February | Total |
|---|---:|---:|---:|
| Input records | 2,964,624 | 3,007,526 | 5,972,150 |
| Accepted records | 2,960,704 | 3,003,855 | 5,964,559 |
| Clean records | 2,721,196 | 2,717,233 | 5,438,429 |
| Warning records | 239,508 | 286,622 | 526,130 |
| Rejected records | 3,920 | 3,671 | 7,591 |
| Rejection rate | 0.1322% | 0.1221% | 0.1271% |

Both monthly partitions passed record-count reconciliation.

Approximately 99.87% of source trip records were retained for
downstream analytical processing.

### Storage Structure

```text
nyc-mobility-silver/
    yellow_taxi/
        year=2024/
            month=01/trips.parquet
            month=02/trips.parquet
    quarantine/
        yellow_taxi/
            year=2024/
                month=01/rejected_trips.parquet
                month=02/rejected_trips.parquet
```

## Gold Layer - Dimensional Modeling

The Gold layer organizes accepted Silver records into dimensional
models and business-ready analytical datasets.

### Dimensional Architecture

```mermaid
flowchart TD
    A[dim_date] --> F[fact_trips]
    B[dim_location] -->|Pickup location| F
    B -->|Dropoff location| F
    C[dim_payment] --> F
    D[dim_vendor] --> F
    F --> G[agg_daily_kpis]
    F --> H[agg_hourly_demand]
    F --> I[agg_zone_performance]
    F --> J[agg_route_performance]
    F --> K[agg_payment_analysis]
```

### Dimension Tables

| Model | Description | Records |
|---|---|---:|
| dim_date | Calendar dates | 60 |
| dim_location | NYC taxi zone reference data | 265 |
| dim_payment | Payment type reference data | 8 |
| dim_vendor | Taxi vendor reference data | 5 |

All four dimensions passed validation and output reconciliation.

The location dimension is a role-playing dimension used for both
pickup and dropoff locations.

### Fact Table

`fact_trips`

Grain: one record per accepted taxi trip.

The fact table contains:

- Pickup and dropoff timestamps.
- Date and location identifiers.
- Payment and vendor identifiers.
- Rate code and passenger information.
- Trip distance, duration, and speed.
- Fare, tips, tolls, taxes, and surcharges.
- Total trip amount.
- Data quality status and warning reasons.
- Silver and Gold processing timestamps.

The fact table preserves 5,964,559 accepted trip records across
January and February 2024.

Quality warnings are retained to support transparent analytical
filtering rather than silently discarding potentially useful data.

### Aggregate Models

Five analytical models provide precomputed metrics at different
levels of granularity.

| Model | Grain | Records |
|---|---|---:|
| agg_daily_kpis | Date | 60 |
| agg_hourly_demand | Date and pickup hour | 1,440 |
| agg_zone_performance | Date and pickup location | 13,438 |
| agg_route_performance | Date, pickup and dropoff location | 416,658 |
| agg_payment_analysis | Date and payment type | 300 |
| Total | | 431,896 |

### Analytical Use Cases

| Model | Business Questions |
|---|---|
| Daily KPIs | How do daily trip volumes and monetary metrics change over time? |
| Hourly demand | Which hours experience the highest taxi demand? |
| Zone performance | Which pickup zones generate the most trips and recorded fares? |
| Route performance | Which origin-destination routes are most frequently traveled? |
| Payment analysis | How do payment behavior and recorded tips vary by payment type? |

### Aggregate Metrics

Each aggregate model includes:

- Trip count.
- Warning trip count and warning rate.
- Total and average fare.
- Total and average trip amount.
- Total and average recorded tips.
- Total and average trip distance.
- Total and average trip duration.
- Sum and average of individual trip speeds.
- Non-null observation counts for numerical metrics.

Metric sums and observation counts are preserved to support
correct weighted aggregation across dates and analytical groups.

For example:

```sql
SELECT
    SUM(total_fare) / NULLIF(SUM(fare_count), 0)
        AS weighted_avg_fare
FROM daily_kpis;
```

This avoids the incorrect practice of averaging precomputed
averages without considering group sizes.

Recorded tips may not represent all cash tips. Total trip amount
should not be interpreted as net business revenue or driver profit.

### Gold Storage Structure

```text
nyc-mobility-gold/
    dimensions/
        dim_date.parquet
        dim_location.parquet
        dim_payment.parquet
        dim_vendor.parquet
    facts/
        fact_trips/
            year=2024/
                month=01/trips.parquet
                month=02/trips.parquet
    aggregates/
        agg_daily_kpis/
        agg_hourly_demand/
        agg_zone_performance/
        agg_route_performance/
        agg_payment_analysis/
```

Each aggregate model is partitioned by year and month:

```text
aggregates/<model_name>/year=2024/month=01/data.parquet
aggregates/<model_name>/year=2024/month=02/data.parquet
```

## Data Validation and Reconciliation

Data reliability is a core design requirement of the platform.

Validation is performed throughout ingestion, transformation,
dimensional modeling, and aggregate generation.

### Validation Controls

- Required source column validation.
- Source file checksum verification.
- Storage object metadata verification.
- Configurable record-level quality rules.
- Source-to-target record-count reconciliation.
- Dimension validation.
- Aggregate grain uniqueness checks.
- Missing aggregate key detection.
- Aggregate metric reconciliation against fact records.
- Monthly partition validation.
- Repeatable partition processing.
- Cross-partition isolation verification.

### Gold Aggregate Reconciliation

All five aggregate models were reconciled against the fact table
for both monthly partitions.

| Reconciliation Metric | January | February |
|---|---|---|
| Trip count | Passed | Passed |
| Warning trip count | Passed | Passed |
| Total fare | Passed | Passed |
| Total trip amount | Passed | Passed |
| Total recorded tips | Passed | Passed |

All monetary reconciliation differences were zero when rounded
to two decimal places.

### Monthly Analytical Results

| Metric | January 2024 | February 2024 |
|---|---:|---:|
| Days | 31 | 29 |
| Trips | 2,960,704 | 3,003,855 |
| Warning trips | 239,508 | 286,622 |
| Total fare | $53,739,506.13 | $54,165,683.78 |
| Total trip amount | $79,283,852.58 | $79,933,869.64 |
| Total recorded tips | $9,878,421.06 | $9,923,324.97 |

### Idempotency and Partition Isolation

January aggregate partitions were rebuilt after capturing baseline
data and February object metadata.

Post-reprocessing validation confirmed:

- All ten aggregate partitions retained their expected row counts.
- Zero data mismatches under the configured comparison criteria.
- Zero duplicate aggregate keys.
- All five February storage objects retained their original metadata.
- Reprocessing January did not modify February aggregate data.

Floating-point metrics in rebuilt partitions were compared using
a numerical tolerance to accommodate floating-point arithmetic.

## Audit Logging

Pipeline execution metadata is recorded using structured JSONL
audit logs.

```text
logs/
    ingestion_audit.jsonl
    transformation_audit.jsonl
    gold_audit.jsonl
```

Audit information includes execution identifiers, processing status,
source and destination paths, record counts, quality metrics,
reconciliation results, processing duration, and error details,
as applicable to each pipeline stage.

## Repository Structure

```text
nyc-mobility-data-platform/
    configs/
        sources.yaml
        quality_rules.yaml
    notebooks/
        explore_data.py
    src/
        ingestion/
            ingest.py
        transformation/
            bronze_to_silver.py
            evaluate_quality.py
            profile_bronze.py
            profile_distributions.py
            quality_rules.py
        gold/
            build_dimensions.py
            build_fact_trips.py
            build_aggregates.py
        utils/
            audit.py
            duckdb_connection.py
            init_storage.py
            s3_storage.py
    tests/
        test_audit.py
        test_bronze_to_silver.py
        test_build_aggregates.py
        test_build_dimensions.py
        test_build_fact_trips.py
        test_ingestion.py
        test_quality_rules.py
        test_s3_storage.py
    docker-compose.yml
    pyproject.toml
    uv.lock
    README.md
```

## Getting Started

### Prerequisites

- Python 3.11 or a compatible newer version.
- uv package manager.
- Docker with Docker Compose.
- Git.
- Internet access for source dataset downloads.

### 1. Clone the Repository

```bash
git clone https://github.com/abinanth12/nyc-mobility-data-platform.git
cd nyc-mobility-data-platform
```

### 2. Install Dependencies

```bash
uv sync
```

### 3. Configure Local Credentials

Create a `.env` file in the repository root.

```dotenv
MINIO_ROOT_USER=your_local_username
MINIO_ROOT_PASSWORD=your_local_password
```

Choose your own local development credentials.

The `.env` file is excluded from version control.

### 4. Start Object Storage

```bash
docker compose up -d
```

Local MinIO endpoints:

- S3 API: http://localhost:9000
- Web console: http://localhost:19001

### 5. Initialize Storage Buckets

```bash
uv run python -m src.utils.init_storage
```

### 6. Run Bronze Ingestion

```bash
uv run python -m src.ingestion.ingest --year 2024 --month 1
uv run python -m src.ingestion.ingest --year 2024 --month 2
```

### 7. Run Silver Transformations

```bash
uv run python -m src.transformation.bronze_to_silver --year 2024 --month 1
uv run python -m src.transformation.bronze_to_silver --year 2024 --month 2
```

### 8. Build Gold Dimensions

```bash
uv run python -m src.gold.build_dimensions
```

### 9. Build Gold Fact Partitions

```bash
uv run python -m src.gold.build_fact_trips --year 2024 --month 1
uv run python -m src.gold.build_fact_trips --year 2024 --month 2
```

### 10. Build Gold Aggregate Models

```bash
uv run python -m src.gold.build_aggregates --year 2024 --month 1
uv run python -m src.gold.build_aggregates --year 2024 --month 2
```

The generated datasets can be inspected using the MinIO console
or queried directly through DuckDB.

## Example Analytical Query

Query monthly trip volumes and weighted average fares directly
from the Gold aggregate layer.

```python
from src.utils.duckdb_connection import create_duckdb_connection

con = create_duckdb_connection()

try:
    result = con.execute("""
        SELECT
            year,
            month,
            SUM(trip_count) AS total_trips,
            ROUND(SUM(total_fare), 2) AS total_fare,
            ROUND(
                SUM(total_fare) / NULLIF(SUM(fare_count), 0),
                2
            ) AS avg_fare
        FROM read_parquet(
            's3://nyc-mobility-gold/aggregates/'
            || 'agg_daily_kpis/**/*.parquet',
            hive_partitioning=true
        )
        GROUP BY year, month
        ORDER BY year, month
    """).df()

    print(result.to_string(index=False))
finally:
    con.close()
```

## Automated Testing

The project currently contains 155 passing automated tests,
including 58 tests dedicated to Gold aggregate generation.

Testing covers:

- Source ingestion and file validation.
- S3-compatible object storage.
- Data quality classification.
- Audit logging.
- Bronze-to-Silver transformation.
- Dimension generation.
- Fact table generation.
- Aggregate model generation.
- Reconciliation failure handling.
- Missing and duplicate aggregate keys.
- Empty and invalid source partitions.
- Idempotent partition reprocessing.
- Cross-partition isolation.

Run the complete test suite:

```bash
uv run pytest -v
```

Run Gold aggregate tests independently:

```bash
uv run pytest tests/test_build_aggregates.py -v
```

Run static code analysis:

```bash
uv run ruff check .
```

Latest local validation:

```text
155 passed in 21.75s
All Ruff checks passed
```

## Design Decisions

### Local S3-Compatible Infrastructure

MinIO provides S3-compatible object storage without requiring
paid cloud infrastructure.

The storage interface demonstrates object storage integration
while keeping development reproducible and cost-effective.

### DuckDB for Analytical Processing

DuckDB enables SQL-based transformations directly over Parquet
datasets and provides an efficient analytical engine for the
current single-machine workload.

### Partition-Based Processing

Monthly partitions allow targeted processing and historical
reprocessing without rebuilding unrelated monthly fact and
aggregate datasets.

### Data Quality Transparency

Rejected records are quarantined rather than silently removed.
Accepted records with warnings retain their quality flags and
warning reasons for downstream analysis.

### Dimensional Modeling

Fact and dimension tables provide a consistent analytical
foundation, while precomputed aggregates reduce the amount
of data required for common analytical queries.

## Project Roadmap

### Completed

- [x] Project environment and repository setup
- [x] Source data exploration and profiling
- [x] Configuration-driven ingestion
- [x] Docker-based local infrastructure
- [x] Bronze object storage integration
- [x] Silver transformation pipeline
- [x] Configurable data quality framework
- [x] Rejected record quarantine
- [x] Structured pipeline audit logging
- [x] Gold dimension tables
- [x] Gold fact table
- [x] Gold aggregate models
- [x] Source-to-target reconciliation
- [x] Partition reprocessing validation
- [x] Partition isolation validation
- [x] Automated testing

### Upcoming

- [ ] Apache Airflow pipeline orchestration
- [ ] PostgreSQL analytical serving layer
- [ ] dbt analytical transformations
- [ ] Streamlit analytics dashboard
- [ ] GitHub Actions CI/CD
- [ ] Pipeline monitoring and operational documentation
- [ ] Additional monthly datasets
- [ ] Analytical findings and business recommendations

## Current Scope and Limitations

The platform currently processes January and February 2024
Yellow Taxi data using local, single-machine infrastructure.

The implementation is not yet deployed to AWS or a distributed
processing environment.

Pipeline stages are currently executed through individual
command-line modules. Automated scheduling and orchestration
are planned for future development.

## Project Status

Active development.

The Bronze, Silver, and Gold data layers are implemented and
validated against approximately 6 million source trip records.

The next development phase focuses on pipeline orchestration,
analytical serving, and business-facing data consumption.
