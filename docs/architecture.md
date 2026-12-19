# CDEBite Data Platform Architecture

## 1. Logical architecture

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        PG["Supabase PostgreSQL"]
        S3SRC["Source Amazon S3<br/>app_events<br/>driver_gps_pings"]
        GS["Google Sheets<br/>Operational datasets"]
    end

    subgraph Ingestion["Python Ingestion Layer"]
        PGP["PostgreSQL Pipeline"]
        S3P["S3 Parquet Pipeline"]
        GSP["Google Sheets Pipeline"]
    end

    subgraph Lake["Amazon S3 Data Lake"]
        RAW["Raw Parquet Data<br/>Partitioned datasets"]
        META["Manifests<br/>Watermarks<br/>Ingestion metadata"]
    end

    subgraph Warehouse["Snowflake"]
        STAGE["External Stage"]
        R["RAW"]
        ST["STAGING"]
        INT["INTERMEDIATE"]
        MART["MARTS"]
    end

    subgraph Orchestration["Workflow Orchestration"]
        AF["Apache Airflow"]
        DBT["dbt Run and Test"]
    end

    subgraph Delivery["Engineering and Delivery"]
        TF["Terraform"]
        DOCKER["Docker"]
        CI["GitHub Actions CI/CD"]
        GHCR["GitHub Container Registry"]
    end

    PG --> PGP
    S3SRC --> S3P
    GS --> GSP

    PGP --> RAW
    S3P --> RAW
    GSP --> RAW

    PGP --> META
    S3P --> META
    GSP --> META

    RAW --> STAGE
    STAGE --> R
    R --> ST
    ST --> INT
    INT --> MART

    AF --> S3P
    AF --> DBT
    DBT --> ST
    DBT --> INT
    DBT --> MART

    TF --> Lake
    TF --> Warehouse
    DOCKER --> CI
    CI --> GHCR
```

## 2. Data transformation flow

```mermaid
flowchart LR
    A["S3 Parquet Sources"] --> B["S3 Raw Data Lake"]
    B --> C["Snowflake External Stage"]
    C --> D["RAW Tables"]
    D --> E["STAGING Models"]
    E --> F["INTERMEDIATE Models"]
    F --> G["MARTS Models"]
    G --> H["Analytics and Reporting"]
```

## 3. Current execution boundary

The verified end-to-end data path currently covers:

- S3 app_events.
- S3 driver_gps_pings.
- S3 raw Parquet storage.
- Snowflake raw tables.
- dbt staging, intermediate and mart models.
- dbt data quality tests.

PostgreSQL and Google Sheets ingestion implementations exist, but their live source records have not been included in the verified Snowflake load.

The Airflow DAG has been authored but its execution remains pending.

## 4. Infrastructure and delivery

Terraform provisions infrastructure. Docker packages the application and Airflow runtime. GitHub Actions provides automated quality checks and the configured image publishing workflow.

The Airflow image build, registry publication and full orchestration execution remain outstanding validation activities.
