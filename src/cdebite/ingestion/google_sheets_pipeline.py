"""Integrated Google Sheets ingestion pipeline for CDEBite."""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from cdebite.common.config import (
    require_source_transfer_authorization,
)
from cdebite.common.exceptions import ExtractionError
from cdebite.common.logger import get_logger
from cdebite.common.manifest import (
    ManifestManager,
    build_manifest,
)
from cdebite.common.parquet import (
    enrich_metadata,
    serialize_parquet,
)
from cdebite.common.storage import S3Storage
from cdebite.ingestion.google_sheets import GoogleSheetsExtractor

logger = get_logger(__name__)


class GoogleSheetsIngestionPipeline:
    """Coordinate Google Sheets ingestion into the S3 data lake."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize pipeline dependencies."""

        self.config = config
        self.source_config = config["sources"]["google_sheets"]
        self.destination = config["destination"]

        self.raw_prefix = self.destination[
            "raw_prefix"
        ].strip("/")

        self.compression = self.destination["compression"]

        self.extractor = GoogleSheetsExtractor(config)
        self.storage = S3Storage(config)

        self.manifest_manager = ManifestManager(
            self.storage,
            config,
        )

    def generate_batch_id(self) -> str:
        """Generate a unique ingestion batch identifier."""

        timestamp = datetime.now(UTC).strftime(
            "%Y%m%dT%H%M%SZ"
        )

        return f"{timestamp}-{uuid4().hex[:12]}"

    def build_object_key(
        self,
        dataset_name: str,
        batch_id: str,
        ingested_at: datetime,
        part_number: int,
    ) -> str:
        """Construct a partitioned destination S3 object key."""

        ingestion_date = ingested_at.astimezone(
            UTC
        ).strftime("%Y-%m-%d")

        return (
            f"{self.raw_prefix}/google_sheets/"
            f"{dataset_name}/"
            f"ingestion_date={ingestion_date}/"
            f"batch_id={batch_id}/"
            f"part-{part_number:05d}.parquet"
        )

    def ingest_dataset(
        self,
        dataset_name: str,
    ) -> dict[str, Any]:
        """Extract and persist a configured Google Sheets dataset."""

        require_source_transfer_authorization(
            self.config
        )

        datasets = self.source_config["datasets"]

        if dataset_name not in datasets:
            raise ExtractionError(
                f"Unconfigured Google Sheets dataset: {dataset_name}"
            )

        dataset_config = datasets[dataset_name]

        extraction_mode = dataset_config.get(
            "extraction_mode"
        )

        if extraction_mode != "snapshot":
            raise ExtractionError(
                "Google Sheets datasets must use snapshot extraction"
            )

        batch_id = self.generate_batch_id()
        started_at = datetime.now(UTC)

        logger.info(
            "Google Sheets ingestion started: "
            "dataset=%s mode=%s batch=%s",
            dataset_name,
            extraction_mode,
            batch_id,
        )

        files = []
        total_records = 0

        for part_number, table in enumerate(
            self.extractor.extract_batches(dataset_name),
            start=1,
        ):
            enriched = enrich_metadata(
                table=table,
                source_system="google_sheets",
                source_dataset=dataset_name,
                batch_id=batch_id,
                ingested_at=started_at,
            )

            content = serialize_parquet(
                enriched,
                compression=self.compression,
            )

            key = self.build_object_key(
                dataset_name=dataset_name,
                batch_id=batch_id,
                ingested_at=started_at,
                part_number=part_number,
            )

            uploaded = self.storage.upload_bytes(
                key=key,
                content=content,
                content_type="application/octet-stream",
            )

            uploaded["record_count"] = table.num_rows
            files.append(uploaded)
            total_records += table.num_rows

            logger.info(
                "Google Sheets ingestion part persisted: "
                "dataset=%s part=%d records=%d",
                dataset_name,
                part_number,
                table.num_rows,
            )

        completed_at = datetime.now(UTC)

        manifest = build_manifest(
            batch_id=batch_id,
            source_system="google_sheets",
            source_dataset=dataset_name,
            extraction_mode=extraction_mode,
            started_at=started_at,
            completed_at=completed_at,
            record_count=total_records,
            files=files,
        )

        manifest_result = self.manifest_manager.save_manifest(
            manifest
        )

        logger.info(
            "Google Sheets ingestion completed: "
            "dataset=%s batch=%s records=%d files=%d",
            dataset_name,
            batch_id,
            total_records,
            len(files),
        )

        return {
            "source_system": "google_sheets",
            "source_dataset": dataset_name,
            "batch_id": batch_id,
            "extraction_mode": extraction_mode,
            "record_count": total_records,
            "file_count": len(files),
            "manifest_key": manifest_result["key"],
            "watermark_committed": False,
            "status": "SUCCESS",
        }

    def ingest_all(self) -> list[dict[str, Any]]:
        """Sequentially ingest all configured Google Sheets datasets."""

        require_source_transfer_authorization(
            self.config
        )

        results = []

        for dataset_name in self.source_config["datasets"]:
            result = self.ingest_dataset(dataset_name)
            results.append(result)

        logger.info(
            "Google Sheets ingestion completed: datasets=%d",
            len(results),
        )

        return results
