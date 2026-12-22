# CDEBite Data Platform - Source Inventory

**Date:** 2026-12-10  
**Status:** Initial structural profiling completed; ingestion and orchestration subsequently validated

## 1. Source Systems

| Source System | Datasets | Records |
|---|---:|---:|
| Supabase PostgreSQL | 6 | 73,851 |
| Amazon S3 | 2 | 157,563 |
| Google Sheets | 4 | 4,379 |
| Total | 12 | 235,793 |

## 2. PostgreSQL Source

- Database: postgres
- Schema: cde_capstone_project
- PostgreSQL version: 17.12
- Port: 5432
- Authentication: AWS SSM Parameter Store
- AWS CLI profile: cde-source

| Table | Records | Columns | Extraction Strategy |
|---|---:|---:|---|
| users | 2000 | 8 | Incremental |
| restaurants | 120 | 11 | Incremental |
| orders | 15500 | 18 | Incremental |
| order_items | 38754 | 8 | Full snapshot |
| payments | 17327 | 10 | Incremental |
| couriers | 150 | 6 | Full snapshot |

Incremental extraction will initially use the updated_at column as the watermark. Tables without an updated_at column will use full snapshots.

## 3. Amazon S3 Source

- Bucket: cde-capstone-project
- Region: eu-central-1
- AWS CLI profile: cde-source
- File format: Parquet
- Compression indicated: Snappy
- Partitioning: year/month/day
- Observed date coverage: 2026-10-01 to 2026-10-31

| Dataset | Files | Records | Columns | Size (MiB) |
|---|---:|---:|---:|---:|
| app_events | 31 | 77490 | 13 | 6.42 |
| driver_gps_pings | 31 | 80073 | 12 | 7.13 |
| Total | 62 | 157563 | 25 | 13.55 |

### Observations

- No schema mismatches detected.
- Timestamp fields use UTC.
- Partition values are encoded in object paths.
- Event properties are stored as strings.
- Incremental ingestion will use object-level tracking and ingestion manifests.

## 4. Google Sheets Source

- Authentication: Google Cloud service account
- Access scope: Read-only
- Extraction method: Google Sheets API
- Proposed extraction strategy: Full snapshots

| Dataset | Records | Columns |
|---|---:|---:|
| support_refunds_disputes | 662 | 6 |
| restaurant_commission_contracts | 240 | 7 |
| marketing_campaigns_promos | 5 | 9 |
| courier_shifts_incentives | 3472 | 8 |
| Total | 4379 | 30 |

## 5. Raw Data Storage Strategy

The ingestion architecture uses Amazon S3 as the data lake and Parquet as the storage format for extracted datasets.

Destination prefixes:

- raw/postgres/
- raw/s3/
- raw/google_sheets/
- metadata/manifests/
- metadata/watermarks/

Source values are retained with ingestion metadata appended for traceability. Repeated full-snapshot ingestion can append additional raw records. Snapshot-based staging models deduplicate by business key and retain the latest version using ingestion timestamp and batch metadata.

Incremental extraction is used for PostgreSQL tables with an updated_at watermark. PostgreSQL tables without a suitable watermark and the Google Sheets datasets use snapshot extraction. S3 ingestion uses object-level tracking and manifests.

Business transformations and analytical models are implemented using dbt.

## 6. Validation Scripts

- scripts/test_google_sheets.py
- scripts/profile_google_sheets.py
- scripts/inspect_postgres_credentials.py
- scripts/test_postgres.py
- scripts/profile_postgres.py
- scripts/profile_s3.py

## 7. Validation Status and Remaining Considerations

The project has completed the core ingestion, Snowflake loading and dbt orchestration workflow across all three source systems.

Validated results include:

- 16 dbt models built successfully.
- 43 dbt data tests passed.
- Snapshot staging models enforce business-key deduplication.
- S3 GPS staging removes 832 duplicate ping IDs from the original source dataset.
- The ten-task Airflow DAG completed successfully.

The following areas remain appropriate for continued monitoring and business-specific validation:

- Referential integrity across all source domains.
- Business-rule validation beyond the implemented dbt tests.
- Late-arriving data and watermark behavior over longer operating periods.
- Ongoing source-to-destination reconciliation.
- Numeric precision and timestamp behavior for future source changes.

The 43 passing dbt tests establish the implemented test coverage, not proof that every possible business rule has been tested.

## 8. Conclusion

Initial structural profiling identified 12 datasets across PostgreSQL, Amazon S3 and Google Sheets, containing 235,793 source records.

The project subsequently integrated all three source systems through Python ingestion, Amazon S3, Snowflake, dbt and Apache Airflow. The latest successful dbt build produced 16 models and passed 43 data tests. The ten-task Airflow workflow also completed successfully.

The source inventory figures describe the profiled source datasets. They should not be interpreted as guaranteed current raw-table row counts after repeated snapshot ingestion.