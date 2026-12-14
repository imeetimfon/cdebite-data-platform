# CDEBite Unified Data Platform

## 1. Project Overview

The CDEBite Unified Data Platform is a cloud-based data engineering platform developed as part of the Data Engineering Capstone Project.

The platform is designed to consolidate data from multiple operational sources into a centralized data lake, support scalable data processing, and provide reliable, governed datasets for analytics and business intelligence.

The project focuses on building a modular, secure, and extensible data architecture using AWS, Python, PostgreSQL, Snowflake, and infrastructure as code.

## 2. Project Objectives

- Integrate data from PostgreSQL and Google Sheets.
- Build a centralized data lake on Amazon S3.
- Store structured datasets in Parquet format.
- Implement incremental ingestion and snapshot-based extraction.
- Maintain ingestion manifests and watermarks.
- Provision cloud infrastructure using Terraform.
- Integrate Snowflake for downstream data loading and analytics.
- Implement automated testing, validation, and operational safeguards.

## 3. Technology Stack

| Area | Technology |
|---|---|
| Programming language | Python 3.12 |
| Cloud infrastructure | AWS |
| Object storage | Amazon S3 |
| Source database | PostgreSQL |
| Data warehouse | Snowflake |
| Data serialization | Apache Parquet |
| Data processing | PyArrow |
| Infrastructure as Code | Terraform |
| Configuration | YAML, environment variables |
| Testing | Pytest |
| Code quality | Ruff |
| Google Sheets integration | Google Sheets API |

## 4. Repository Structure

```text
cdebite-data-platform/
├── config/
│   └── pipeline.yaml
├── docs/
│   ├── decision_log.md
│   ├── review/
│   ├── screenshots/
│   ├── source_inventory.md
│   └── validation_log.md
├── infrastructure/
│   ├── bootstrap/
│   └── environments/
│       └── dev/
├── scripts/
│   ├── inspect_postgres_credentials.py
│   ├── profile_google_sheets.py
│   ├── profile_postgres.py
│   ├── profile_s3.py
│   ├── run_postgres_ingestion.py
│   ├── test_google_sheets.py
│   ├── test_postgres.py
│   └── test_snowflake_storage.py
├── src/
│   └── cdebite/
│       ├── common/
│       ├── ingestion/
│       └── loading/
├── tests/
│   ├── integration/
│   └── unit/
├── .dockerignore
├── .env.example
├── .gitignore
├── pyproject.toml
├── requirements.txt
└── requirements-dev.txt
```

## 5. Environment Setup

### Prerequisites

- Python 3.12
- AWS CLI
- Configured AWS profiles
- Access to the authorized PostgreSQL source
- Terraform
- Git

### Clone the repository

```bash
git clone <repository-url>
cd cdebite-data-platform
```

### Create and activate a virtual environment

```bash
python3.12 -m venv .venv
source .venv/bin/activate
```

### Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
```

### Configure environment variables

```bash
cp .env.example .env
```

Update `.env` with the appropriate local configuration. Never commit `.env` or credentials to Git.

## 6. AWS Configuration

The platform uses separate AWS profiles for source and destination environments.

| Profile | Purpose |
|---|---|
| `cde-source` | Access to authorized source data resources |
| `cdebite-dev` | Access to destination infrastructure and data lake |

AWS region:

```text
eu-central-1
```

Destination S3 bucket:

```text
cdebite-datalake-454199085321
```

Verify AWS authentication:

```bash
aws sts get-caller-identity --profile cde-source
aws sts get-caller-identity --profile cdebite-dev
```

## 7. PostgreSQL Ingestion

The PostgreSQL ingestion implementation supports:

- Source connectivity and schema discovery.
- Arrow schema mapping.
- Batch-based extraction.
- Incremental ingestion using watermarks.
- Snapshot-based extraction.
- Parquet serialization.
- S3 persistence.
- Manifest generation and ingestion tracking.
- Read-only source database access.

Configured source tables:

| Table | Extraction strategy |
|---|---|
| users | Incremental |
| restaurants | Incremental |
| orders | Incremental |
| order_items | Snapshot |
| payments | Incremental |
| couriers | Snapshot |

### CLI operations

Display available options:

```bash
python scripts/run_postgres_ingestion.py --help
```

Check source connectivity:

```bash
python scripts/run_postgres_ingestion.py --check
```

List configured tables:

```bash
python scripts/run_postgres_ingestion.py --list-tables
```

Execute a table ingestion only when explicitly authorized and the transfer safeguards have been satisfied:

```bash
python scripts/run_postgres_ingestion.py --table orders
```

## 8. Data Transfer Safety

The project includes an explicit safeguard against accidental source-data transfer.

The default setting is:

```dotenv
ALLOW_SOURCE_DATA_TRANSFER=false
```

This setting must remain disabled unless actual source-data transfer has been explicitly authorized and all applicable access and data-handling requirements have been satisfied.

Synthetic integration tests are used to validate ingestion and storage behaviour without transferring actual source records.

## 9. Testing and Code Quality

Run unit tests:

```bash
PYTHONPATH=src python -m pytest tests/unit/ -q
```

Run synthetic AWS integration tests:

```bash
RUN_AWS_INTEGRATION_TESTS=true PYTHONPATH=src python -m pytest tests/integration/ -v -s
```

Run Ruff:

```bash
python -m ruff check .
```

Compile Python files:

```bash
python -m compileall -q src scripts tests
```

## 10. Infrastructure

Terraform configurations are maintained under:

```text
infrastructure/
├── bootstrap/
└── environments/
    └── dev/
```

The infrastructure code covers AWS data lake resources and Snowflake-related integration components.

Terraform plans should be reviewed before applying infrastructure changes.

## 11. Current Implementation Status

The following components have been implemented and validated:

- Shared configuration and logging utilities.
- Parquet serialization.
- S3 storage utilities.
- Manifest management.
- Watermark management.
- PostgreSQL connectivity and extraction.
- PostgreSQL schema discovery and Arrow mapping.
- Batch extraction.
- PostgreSQL ingestion pipeline.
- CLI execution interface.
- Synthetic AWS integration testing.

Latest recorded validation:

| Validation | Result |
|---|---|
| Unit tests | 126 passed |
| Synthetic integration tests | 1 passed |
| Ruff | All checks passed |
| Actual source records transferred during synthetic validation | 0 |

Additional implementation, integration, infrastructure, documentation, and review activities remain part of the capstone delivery.

## 12. Documentation

Project documentation is maintained in the `docs/` directory.

- `source_inventory.md`: Source data inventory.
- `decision_log.md`: Architectural and implementation decisions.
- `validation_log.md`: Testing and validation records.
- `deployment/docker_setup.md`: Docker image build, container execution, credential management, security controls, and validation.
- `review/`: Project review preparation materials.

The root-level `Dockerfile` and `compose.yaml` define the containerized application runtime and local orchestration.

## 13. Security and Credential Management

- AWS credentials are managed through AWS profiles.
- PostgreSQL credentials are retrieved from AWS Systems Manager Parameter Store.
- Google service-account credentials are stored outside the repository.
- Environment files and private keys are excluded from Git.
- Source database connections use SSL and read-only transaction settings.
- Synthetic data is used for integration validation.

## 14. Project Status

This repository represents the working implementation of the CDEBite Unified Data Platform capstone. Components are being developed and validated incrementally, with testing and documentation maintained alongside implementation.

**Data Engineering Capstone Project**
