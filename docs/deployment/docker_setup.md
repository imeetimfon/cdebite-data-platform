# Docker Deployment and Local Execution

## 1. Overview

This document describes how to build and run the CDEBite Unified Data Platform using Docker and Docker Compose.

The container provides a consistent runtime for the PostgreSQL ingestion CLI. Source data transfer remains disabled by default.

## 2. Container Architecture

The container uses:

- Python 3.12 slim as the base image.
- Dependencies defined in `requirements.txt`.
- Application source code, configuration, and ingestion scripts.
- A dedicated non-root application user.
- Docker Compose for local orchestration and credential mounting.

The default container command performs a configuration readiness check.

## 3. Docker Image

The root-level `Dockerfile` builds the application image:

`cdebite-data-platform:0.1.0`

The image installs dependencies, copies the application files, creates a dedicated application user, and runs the application without root privileges.

## 4. User and File Permissions

The Docker build accepts an `APP_UID` argument.

On macOS, build the image using the local user ID:

```bash
docker build \
  --build-arg APP_UID="$(id -u)" \
  -t cdebite-data-platform:0.1.0 .
```

Matching the container user ID to the host user ID allows access to owner-restricted credential files mounted into the container.

## 5. Credential Management

Credentials are not copied into the Docker image.

Docker Compose mounts these host resources as read-only:

- AWS configuration: `${HOME}/.aws`
- Google service-account file: `${HOME}/.config/cdebite/secrets/google-service-account.json`

Inside the container, the Google credential file is available at:

`/run/secrets/google-service-account.json`

The Compose configuration sets `GOOGLE_APPLICATION_CREDENTIALS` to this path.

The local `.env` file provides environment-specific configuration. It is excluded from the Docker build context and must not be committed to Git.

## 6. Initial Setup

### Prerequisites

Install and start Docker Desktop.

Verify the installation:

```bash
docker --version
docker compose version
docker info
```

Ensure the required credential files exist at the configured host paths.

### Environment configuration

If `.env` does not already exist, create it from the example:

```bash
cp .env.example .env
```

Edit the file locally with the required environment-specific values.

Never put credentials in source files, Dockerfiles, Compose files, or documentation.

### Build the image

```bash
docker build \
  --build-arg APP_UID="$(id -u)" \
  -t cdebite-data-platform:0.1.0 .
```

Alternatively:

```bash
docker compose build
```

## 7. Running the Container

### Configuration readiness check

```bash
docker compose run --rm cdebite
```

The readiness check reports configuration information, including enabled sources, AWS profile names, destination bucket, batch size, configured PostgreSQL tables, and source-transfer authorization status.

This check does not transfer source records.

### List configured PostgreSQL tables

```bash
docker compose run --rm cdebite --list-tables
```

### Run an explicit configuration check

```bash
docker compose run --rm cdebite --check
```

### Single-table ingestion

```bash
docker compose run --rm cdebite --table users
```

### All-table ingestion

```bash
docker compose run --rm cdebite --all
```

The ingestion commands require source-transfer authorization and must fail closed when authorization is disabled.

## 8. Source-Transfer Safety

Source data transfer is disabled by default.

The Compose configuration explicitly sets:

`ALLOW_SOURCE_DATA_TRANSFER=false`

The application checks this authorization before starting ingestion.

Consequently, the single-table and all-table ingestion commands must not transfer source records while authorization remains disabled.

An authorization error in this situation is expected. It confirms that the safety control is working.

Do not enable source transfer as part of routine container validation.

## 9. Validation Results

The containerization implementation has passed these checks:

| Validation | Result |
|---|---|
| Docker image build | Passed |
| Docker Compose configuration | Passed |
| Non-root container execution | Passed |
| Host UID alignment | Passed |
| Configuration readiness check | Passed |
| PostgreSQL table listing | Passed |
| Single-table authorization guard | Passed |
| Full-ingestion authorization guard | Passed |
| Source records transferred during validation | None |

The readiness check confirmed six configured PostgreSQL tables and reported `source_transfer_authorized` as `false`.

## 10. Troubleshooting

### Docker daemon unavailable

Start Docker Desktop and verify:

```bash
docker info
```

### Docker Hub DNS or image-pull failure

Check network connectivity and retry when Docker Hub is reachable.

If the base image is already cached locally, a build may succeed without downloading it again.

### Missing credential files

Verify that the AWS directory and Google service-account file exist at the host paths specified in `compose.yaml`.

Do not copy credentials into the repository as a workaround.

### Configuration check failure

Review `.env` and `config/pipeline.yaml`. Confirm that required environment variables and credential paths are configured.

Do not disclose credential values when sharing diagnostic output.

### Source-transfer authorization error

This is expected when `ALLOW_SOURCE_DATA_TRANSFER=false`. It is a safety control, not a Docker execution failure.

## 11. Security Considerations

- Run the application as a non-root user.
- Keep `.env` and credentials outside the image.
- Mount AWS and Google credentials read-only.
- Exclude private credentials from Git.
- Preserve the source-transfer authorization guard.
- Require explicit authorization and an approved execution plan before transferring source data.

## 12. Current Scope

The Docker implementation provides a local containerized runtime for the PostgreSQL ingestion CLI.

It does not constitute a production deployment. Production orchestration, infrastructure provisioning, monitoring, scheduling, and operational controls remain separate project activities.
