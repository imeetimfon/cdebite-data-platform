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

## 3. Verified execution boundary

The verified end-to-end workflow integrates all three source systems:

- Supabase PostgreSQL: six source tables.
- Amazon S3: app_events and driver_gps_pings Parquet datasets.
- Google Sheets: four operational datasets.

The ingestion workflows transfer source data into the destination data lake and load the corresponding datasets into Snowflake.

The Snowflake transformation layers are:

1. RAW: ingested source records and ingestion metadata.
2. STAGING: source-specific standardization and snapshot deduplication.
3. INTERMEDIATE: reusable transformation logic.
4. MARTS: analytical models.

The latest successful dbt build produced 16 models and passed 43 data tests.

The Airflow DAG `cdebite_s3_snowflake_pipeline` orchestrates ten tasks covering ingestion, Snowflake loading, dbt execution and dbt testing. Its successful run on 21 December 2026 completed all ten tasks.

Snapshot-based staging models retain the latest record for each business key using ingestion timestamps and batch metadata. This deduplication occurs in staging, not by deleting historical raw ingestion records.

## 4. Infrastructure and delivery

Terraform manages the project's cloud infrastructure. Docker packages the ingestion application and Airflow runtime.

GitHub Actions provides automated quality checks and the Airflow image publishing workflow. The Airflow CD workflow successfully built and published the corrected image to the private GitHub Container Registry following the dependency correction in commit `488aa6a`.

Local Airflow runtime checks confirmed that the service was running, the DAG was registered, no DAG import errors were present, and the DAG was unpaused.

The local runtime smoke checks are distinct from verification that a newly published registry image has been rolled out to that container.
