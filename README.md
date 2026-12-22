# CDEBite Unified Data Platform

A cloud-based data engineering platform for consolidating operational data, storing raw datasets in Amazon S3, loading analytical data into Snowflake, and transforming it with dbt.

**Project:** Data Engineering Capstone
**Business scenario:** CDEBite, Lisbon food delivery platform
**Python:** 3.12
**AWS Region:** eu-central-1

## 1. Architecture

The platform is designed around a layered data architecture:

1. Source systems: PostgreSQL, Amazon S3 and Google Sheets.
2. Ingestion: Python extraction pipelines.
3. Data lake: Amazon S3, with raw Parquet files and ingestion metadata.
4. Warehouse: Snowflake.
5. Transformation: dbt staging, intermediate and marts models.
6. Orchestration: Apache Airflow.
7. Infrastructure: Terraform.
8. Quality and delivery: Pytest, Ruff and GitHub Actions.

See [Architecture Documentation](docs/architecture.md).

## 2. Technology Stack

| Component | Technology |
|---|---|
| Language | Python 3.12 |
| Cloud | AWS |
| Object storage | Amazon S3 |
| Source database | PostgreSQL |
| Data warehouse | Snowflake |
| File format | Apache Parquet |
| Processing | PyArrow |
| Transformation | dbt Core and dbt Snowflake |
| Orchestration | Apache Airflow |
| Containerization | Docker |
| Infrastructure as Code | Terraform |
| Testing | Pytest |
| Code quality | Ruff |
| CI/CD | GitHub Actions |
| Container registry target | GitHub Container Registry |

## 3. Repository Structure

```text
cdebite-data-platform/
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── cd-airflow.yml
├── config/
│   └── pipeline.yaml
├── dags/
│   └── cdebite_s3_snowflake_pipeline.py
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── macros/
│   └── tests/
├── docs/
│   ├── architecture.md
│   ├── decision_log.md
│   ├── deployment/
│   ├── review/
│   ├── screenshots/
│   ├── source_inventory.md
│   └── validation_log.md
├── infrastructure/
│   ├── bootstrap/
│   └── environments/
│       └── dev/
├── scripts/
│   ├── run_postgres_ingestion.py
│   ├── run_google_sheets_ingestion.py
│   ├── run_s3_ingestion.py
│   └── run_snowflake_loading.py
├── src/
│   └── cdebite/
│       ├── common/
│       ├── ingestion/
│       └── loading/
├── tests/
│   ├── integration/
│   └── unit/
├── Dockerfile
├── Dockerfile.airflow
├── compose.yaml
├── compose.airflow.yaml
├── requirements.txt
├── requirements-dev.txt
├── requirements-airflow.txt
└── pyproject.toml
```

## 4. Data Sources

| Source | Datasets | Ingestion mode |
|---|---|---|
| PostgreSQL | users, restaurants, orders, order_items, payments, couriers | Incremental or snapshot |
| Amazon S3 | app_events, driver_gps_pings | Incremental object ingestion |
| Google Sheets | Four operational datasets | Snapshot |

Google Sheets datasets:
- support_refunds_disputes
- restaurant_commission_contracts
- marketing_campaigns_promos
- courier_shifts_incentives

The source ingestion pipelines are implemented, but live extraction of PostgreSQL and Google Sheets data has not been authorized or included in the completed Snowflake load.

## 5. Data Lake

Raw datasets are stored in Amazon S3 using Parquet.

Destination conventions:

```text
raw/
├── s3/
│   ├── app_events/
│   └── driver_gps_pings/
├── postgres/
└── google_sheets/
```

The ingestion framework supports:
- Config-driven extraction.
- Parquet serialization.
- Incremental processing.
- Batch processing.
- Ingestion manifests.
- Watermark management.
- Source and destination separation.
- Explicit transfer authorization.

Source-data transfers are disabled by default:

```dotenv
ALLOW_SOURCE_DATA_TRANSFER=false
```

Do not enable source transfers without explicit authorization.

## 6. Snowflake Warehouse

The Snowflake warehouse contains:

- Database: `CDEBITE_DB`
- Warehouse: `CDEBITE_WH`
- Schemas: `RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`
- External stage: `CDEBITE_DB.RAW.CDEBITE_S3_STAGE`
- Parquet file format: `CDEBITE_DB.RAW.CDEBITE_PARQUET_FORMAT`

The Snowflake loading implementation supports schema inference and Parquet loading through Snowflake stages.

### Verified raw data

| Dataset | Files loaded | Rows loaded |
|---|---:|---:|
| APP_EVENTS | 31 | 77,490 |
| DRIVER_GPS_PINGS | 31 | 80,073 |
| **Total** | **62** | **157,563** |

## 7. dbt Transformation

Six dbt models have been implemented and executed successfully.

| Layer | Model |
|---|---|
| Staging | stg_app_events |
| Staging | stg_driver_gps_pings |
| Intermediate | int_app_events_enriched |
| Intermediate | int_driver_gps_pings_enriched |
| Marts | mart_daily_app_engagement |
| Marts | mart_daily_courier_activity |

### Data quality

The dbt implementation includes:
- Source and model tests.
- Null and uniqueness checks.
- Accepted-value checks.
- GPS coordinate range validation.
- Duplicate GPS ping handling.
- Enrichment and analytical aggregations.

GPS staging deduplicates records using ping identifiers and the latest received timestamp. Raw data is retained.

**Latest dbt validation:** 16 models built and 43 data tests passed.

Some event classifications and GPS speed/accuracy bands use provisional analytical rules.

## 8. Airflow Orchestration

The Airflow DAG is:

`cdebite_s3_snowflake_pipeline`

It defines ten tasks:

1. Ingest app_events from S3.
2. Ingest driver_gps_pings from S3.
3. Ingest PostgreSQL source tables.
4. Ingest Google Sheets datasets.
5. Load app_events into Snowflake.
6. Load driver_gps_pings into Snowflake.
7. Load PostgreSQL datasets into Snowflake.
8. Load Google Sheets datasets into Snowflake.
9. Execute dbt models.
10. Execute dbt tests.

The DAG uses retries, dependency management and manual triggering.

**Current status:** The ten-task DAG completed successfully on 21 December 2026. All ingestion, Snowflake loading, dbt execution and dbt testing tasks succeeded across all three source systems. The DAG remains unpaused. Airflow CD successfully built and published the corrected image to GHCR. Local runtime checks confirmed the Airflow service was running, the DAG was registered, and no DAG import errors were reported.

## 9. Infrastructure as Code

Terraform manages the project's cloud infrastructure, including AWS data lake resources and Snowflake integration resources.

Terraform state uses a remote S3 backend with encryption and state locking.

Infrastructure changes must be reviewed using Terraform plans before applying.

Never commit Terraform state, plans, credentials or private keys.

## 10. Containerization

The project includes:
- `Dockerfile` for the existing ingestion application.
- `Dockerfile.airflow` for the Airflow runtime.
- `compose.yaml` for the existing application.
- `compose.airflow.yaml` for Airflow.

The Airflow image uses a separate Python virtual environment for dbt to isolate its dependencies from Airflow.

The Airflow image was successfully built and published to the private GitHub Container Registry (GHCR). The latest successful Airflow CD publication followed the dependency correction in commit `488aa6a`. The `airflow-latest` image was published successfully to GHCR.

## 11. CI/CD

GitHub Actions workflows:

| Workflow | Responsibility |
|---|---|
| ci.yml | Ruff, Python compilation and pytest |
| cd-airflow.yml | Build and publish the Airflow image to GHCR |

GitHub Actions CI and CD both executed successfully. CI passed linting, compilation and unit tests. CD successfully built and published the Airflow image to GHCR.

## 12. Installation and Configuration

### Prerequisites

- Python 3.12
- AWS CLI
- Terraform
- Docker
- Git
- Snowflake access

### Setup

```bash
git clone <repository-url>
cd cdebite-data-platform

python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt

cp .env.example .env
```

Configure local environment variables and AWS profiles. Keep all credentials outside version control.

Configure the dbt profile at:

```text
~/.dbt/profiles.yml
```

Use environment-variable references for credentials and private key paths.

### Useful commands

```bash
# S3 ingestion options
python scripts/run_s3_ingestion.py --help

# Snowflake loading options
python scripts/run_snowflake_loading.py --help

# dbt validation
dbt debug --project-dir dbt --profiles-dir "$HOME/.dbt"

# dbt execution
dbt run --project-dir dbt --profiles-dir "$HOME/.dbt"

# dbt tests
dbt test --project-dir dbt --profiles-dir "$HOME/.dbt"

# Python tests
python -m pytest -q

# Code quality
python -m ruff check src scripts tests dags

# Python compilation
python -m compileall -q src scripts tests dags
```

## 13. Security Controls

- Environment files are excluded from version control.
- Private keys and credential files are excluded from Docker build contexts.
- AWS profiles separate source and destination access.
- PostgreSQL access is designed around read-only extraction.
- Google Sheets uses read-only API access.
- Source transfers require explicit authorization.
- Terraform state and sensitive variables are excluded from Git.
- No credentials should be embedded in Docker images or GitHub workflows.

## 14. Validation Results

### Verified results

| Validation | Result |
|---|---|
| Python test suite | 214 passed, 1 skipped |
| Ruff | All checks passed |
| Python compilation | Passed |
| Snowflake connection via dbt | Passed |
| dbt parsing | Passed |
| dbt models built | 16 |
| dbt data tests | 43 passed |
| Source inventory | 12 datasets, 235,793 profiled records |
| S3 source files | 62 Parquet files |
| Terraform plan | No changes in the last recorded plan |
| Docker Compose configuration | Valid |
| Airflow DAG import | No import errors |
| Airflow DAG registration | Passed |
| Airflow DAG state | Unpaused |
| Airflow end-to-end run | 10/10 tasks successful |
| GitHub Actions Airflow CD | Successful image build and publication |

The single skipped Python test is the live AWS integration test, which is disabled in the standard test run.

### Source inventory

| Source system | Datasets | Profiled records |
|---|---:|---:|
| PostgreSQL | 6 | 73,851 |
| Amazon S3 | 2 | 157,563 |
| Google Sheets | 4 | 4,379 |
| **Total** | **12** | **235,793** |

These are source inventory/profile counts. They are not a claim that every raw destination table currently contains exactly these counts after repeated ingestion runs.

### S3 data validation

| Dataset | Files | Original source rows | Staging rows |
|---|---:|---:|---:|
| APP_EVENTS | 31 | 77,490 | 77,490 |
| DRIVER_GPS_PINGS | 31 | 80,073 | 79,241 |
| **Total** | **62** | **157,563** | **156,731** |

The GPS staging model removes 832 duplicate ping IDs. Original records remain preserved in RAW.

### dbt validation

The latest successful dbt build completed with:

- 16 models built.
- 43 data tests passed.
- 12 source definitions.
- 59 total build/test operations passed, with no warnings, errors or skipped operations.

Snapshot-based staging models deduplicate records by business key, retaining the latest record using ingestion metadata. Raw ingestion records are retained for traceability.

### Airflow validation

DAG: `cdebite_s3_snowflake_pipeline`

Latest verified successful run:

`manual__2026-12-21T04:49:21+00:00`

All ten tasks completed successfully:

1. `ingest_app_events`
2. `ingest_driver_gps_pings`
3. `ingest_postgres`
4. `ingest_google_sheets`
5. `load_app_events_to_snowflake`
6. `load_driver_gps_to_snowflake`
7. `load_postgres_to_snowflake`
8. `load_google_sheets_to_snowflake`
9. `dbt_run`
10. `dbt_test`

The DAG was subsequently confirmed registered and unpaused. The local Airflow service was running, with no DAG import errors.

### CI/CD validation

The Airflow dependency conflict with the Airflow constraints file was corrected in commit `488aa6a`. The Airflow CD workflow subsequently completed successfully and published the image to GHCR.

The local Airflow runtime smoke checks verified service availability and DAG discovery. They do not independently establish that the running local container had been replaced with the latest GHCR image.

## 15. Project Status

The CDEBite data engineering capstone has completed its core implementation and end-to-end orchestration validation.

Verified delivery includes:

- Three integrated source systems: PostgreSQL, Amazon S3 and Google Sheets.
- Twelve source datasets, with 235,793 records identified during source profiling.
- Python ingestion and Snowflake loading workflows.
- Thirty-one S3 Parquet files per dataset, 62 files in total.
- Sixteen dbt models across staging, intermediate and marts layers.
- Forty-three passing dbt data tests.
- A ten-task Airflow DAG with a successful end-to-end run.
- 214 passing Python tests and one intentionally skipped live integration test.
- Successful Ruff and Python compilation checks.
- Successful Airflow Docker image publication through GitHub Actions CD.
- Terraform infrastructure configuration and a previously verified clean plan.
- Architecture documentation and project management presentation.

The project preserves raw ingestion records and applies business-key deduplication in snapshot-based staging models. Source inventory counts should therefore be distinguished from current raw-table row counts after repeated ingestion.

The management presentation is located at:

`docs/CDEBite Capstone Project_Management Presentation.pptx`

**CDEBite Data Engineering Capstone Project**
