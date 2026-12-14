# CDEBite Data Platform - Architectural Decision Log

## ADR-001: Terraform Remote State Backend

Date: 2026-12-08
Status: Accepted

### Context
The capstone requires Terraform state to be stored
remotely using cloud object storage.

### Decision
Use Amazon S3 as the Terraform remote backend,
with native S3 state locking, versioning,
AES256 encryption and public access protection.

### Rationale
- Centralized and persistent state storage.
- Recovery through object versioning.
- Protection against concurrent state modifications.
- Integration with existing AWS infrastructure.
- No additional DynamoDB locking infrastructure.

### Alternatives Considered
- Local Terraform state.
- S3 with DynamoDB-based state locking.
- HCP Terraform.

### Implementation
A separate bootstrap configuration initially used
local state to create the S3 bucket. The state was
subsequently migrated to the S3 remote backend.

### Trade-offs
- Requires AWS authentication and connectivity.
- Requires protection of the state bucket.
- Incurs minimal S3 storage and request costs.

## ADR-002: Amazon S3 Raw Data Lake

Date: 2026-12-08
Status: Accepted

### Context
CDEBite requires centralized storage for raw datasets
extracted from PostgreSQL, AWS S3 and Google Sheets.

### Decision
Use a dedicated Amazon S3 bucket as the raw data lake,
with Parquet as the standard dataset storage format.

### Rationale
- Scalable object storage.
- Integration with AWS analytical services.
- Separation of storage and computation.
- Preservation of source data for reprocessing.
- Support for partition-based incremental ingestion.

### Security Controls
- AES256 server-side encryption.
- Object versioning.
- Public access blocking.
- Bucket owner enforced object ownership.
- Automatic deletion of bucket contents disabled.

### Proposed Logical Structure
- raw/postgres/
- raw/s3/
- raw/google_sheets/
- metadata/manifests/
- metadata/watermarks/

### Trade-offs
- Object versioning increases storage consumption.
- Lifecycle and retention policies require definition.
- S3 does not directly enforce relational constraints.
- Data quality checks must be implemented downstream.


## ADR-003: Snowflake as the Analytical Data Warehouse

**Date:** December 10, 2026
**Status:** Accepted

### Context

CDEBite requires a scalable analytical data warehouse
capable of integrating multiple source systems, supporting
SQL-based transformations and serving business analytics.

The warehouse must integrate with Amazon S3, dbt,
Apache Airflow and Terraform.

### Alternatives Considered

- Amazon Redshift Serverless
- Snowflake
- PostgreSQL

### Decision

Use Snowflake as the analytical data warehouse,
deployed on AWS in the Frankfurt region.

### Rationale

- Native integration with Amazon S3.
- Separation of storage and compute.
- Native support for Parquet files.
- Compatibility with dbt and Apache Airflow.
- Infrastructure provisioning through Terraform.
- Availability of trial credits for development.
- Reduced operational and infrastructure management overhead.

### Consequences

- Snowflake introduces an additional platform dependency.
- Compute consumption must be monitored.
- Trial credits and expiration must be considered.
- Dedicated runtime roles must be provisioned.
- Source data transfer authorization must be confirmed.

---

## ADR-004: Secure S3-to-Snowflake Storage Integration

**Date:** December 10, 2026
**Status:** Accepted

### Context

Snowflake requires secure access to raw Parquet datasets
stored in the Amazon S3 data lake.

Permanent AWS access keys should not be embedded
within Snowflake or application source code.

### Alternatives Considered

- Permanent AWS access credentials.
- Presigned S3 URLs.
- IAM role-based Snowflake storage integration.

### Decision

Use a Snowflake storage integration backed by a
dedicated AWS IAM role and temporary STS credentials.

### Security Controls

- Read-only S3 permissions.
- Access restricted to the raw/ prefix.
- Explicit Snowflake IAM principal.
- External ID verification.
- S3 public access blocked.
- AES256 server-side encryption.
- Terraform-managed trust and permissions policies.

### Consequences

- No permanent AWS credentials are required by Snowflake.
- Cross-account access is explicitly controlled.
- IAM trust policy changes must be managed through Terraform.
- Separate runtime identities remain necessary.

### Validation

The integration was successfully tested using synthetic
Parquet data, including external stage access, direct
querying, warehouse loading and file-level idempotency.

---

## ADR-005: Layered Snowflake Warehouse Architecture

**Date:** December 10, 2026
**Status:** Accepted

### Context

The platform requires a structured transformation
architecture that separates source-aligned data,
data preparation, business logic and analytical outputs.

### Decision

Implement four schemas within CDEBITE_DB:

- RAW: Source-aligned ingested records.
- STAGING: Data standardization and preparation.
- INTERMEDIATE: Reusable business transformations.
- MARTS: Business-facing analytical models.

Use dbt to implement business transformations across
the STAGING, INTERMEDIATE and MARTS layers.

Configure CDEBITE_WH as an X-SMALL warehouse with
60-second auto-suspend and automatic resume.

### Rationale

- Separation of responsibilities.
- Improved data lineage and traceability.
- Reusable transformation models.
- Independent data quality testing.
- Controlled development compute consumption.
- Compatibility with dimensional modelling.

### Consequences

- Schema-level access privileges must be configured.
- dbt model dependencies must be maintained.
- Warehouse sizing may require adjustment as workloads grow.
- Business logic must be implemented within dbt models.
