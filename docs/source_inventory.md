# CDEBite Data Platform - Source Inventory

**Date:** 2026-12-10  
**Status:** Initial structural profiling completed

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

All source datasets will be stored in Amazon S3 using Parquet.

Destination prefixes:

- raw/postgres/
- raw/s3/
- raw/google_sheets/
- metadata/manifests/
- metadata/watermarks/

Source values will be preserved, with ingestion metadata appended for traceability.

Business transformations will be implemented using dbt.

## 6. Validation Scripts

- scripts/test_google_sheets.py
- scripts/profile_google_sheets.py
- scripts/inspect_postgres_credentials.py
- scripts/test_postgres.py
- scripts/profile_postgres.py
- scripts/profile_s3.py

## 7. Outstanding Data Quality Checks

- Primary key uniqueness.
- Duplicate records.
- Referential integrity.
- Numeric precision and scale.
- Timestamp validity.
- Business rule compliance.
- JSON validity.
- Incremental watermark reliability.
- Late-arriving data handling.
- Source-to-destination reconciliation.

## 8. Conclusion

All three source systems have been accessed programmatically. Initial structural profiling confirms 12 accessible datasets containing 235,793 records.

The observed data volumes support a lightweight batch ingestion architecture using Python, PyArrow, Amazon S3, Snowflake, dbt and Apache Airflow.

Extraction strategies remain provisional until detailed data quality and incremental processing tests are completed.