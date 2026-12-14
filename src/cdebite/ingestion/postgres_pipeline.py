"""Integrated PostgreSQL ingestion pipeline for CDEBite."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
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
from cdebite.common.watermark import WatermarkManager
from cdebite.ingestion.postgres import PostgresExtractor
from cdebite.ingestion.postgres_batch import (
    PostgresBatchExtractor,
)

logger = get_logger(__name__)


class PostgresIngestionPipeline:
    """Coordinate PostgreSQL ingestion into the S3 data lake."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize pipeline dependencies."""

        self.config = config
        self.source_config = config["sources"]["postgres"]
        self.destination = config["destination"]

        self.raw_prefix = self.destination[
            "raw_prefix"
        ].strip("/")

        self.compression = self.destination[
            "compression"
        ]

        self.extractor = PostgresExtractor(config)

        self.batch_extractor = PostgresBatchExtractor(
            self.extractor
        )

        self.storage = S3Storage(config)

        self.manifest_manager = ManifestManager(
            self.storage,
            config,
        )

        self.watermark_manager = WatermarkManager(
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
        table_name: str,
        batch_id: str,
        ingested_at: datetime,
        part_number: int,
    ) -> str:
        """Construct a partitioned destination S3 object key."""

        ingestion_date = ingested_at.astimezone(
            UTC
        ).strftime("%Y-%m-%d")

        return (
            f"{self.raw_prefix}/postgres/"
            f"{table_name}/"
            f"ingestion_date={ingestion_date}/"
            f"batch_id={batch_id}/"
            f"part-{part_number:05d}.parquet"
        )

    def ingest_table(
        self,
        table_name: str,
    ) -> dict[str, Any]:
        """Extract and persist a configured PostgreSQL table."""

        require_source_transfer_authorization(
            self.config
        )

        tables = self.source_config["tables"]

        if table_name not in tables:
            raise ExtractionError(
                f"Unconfigured source table: {table_name}"
            )

        table_config = tables[table_name]

        extraction_mode = table_config[
            "extraction_mode"
        ]

        if extraction_mode not in {
            "incremental",
            "snapshot",
        }:
            raise ExtractionError(
                f"Invalid extraction mode: {extraction_mode}"
            )

        batch_id = self.generate_batch_id()
        started_at = datetime.now(UTC)

        lower_bound = None
        upper_bound = None
        previous_watermark = None

        if extraction_mode == "incremental":
            previous_watermark = (
                self.watermark_manager.get_watermark(
                    "postgres",
                    table_name,
                )
            )

            upper_bound = started_at

            if previous_watermark is not None:
                if previous_watermark > upper_bound:
                    raise ExtractionError(
                        "Existing watermark exceeds upper bound"
                    )

                # Re-read a controlled historical window.
                lower_bound = (
                    previous_watermark
                    - timedelta(minutes=5)
                )

        logger.info(
            "Ingestion started: "
            "table=%s mode=%s batch=%s",
            table_name,
            extraction_mode,
            batch_id,
        )

        files = []
        total_records = 0

        with closing(
            self.batch_extractor.extract_batches(
                table_name=table_name,
                lower_bound=lower_bound,
                upper_bound=upper_bound,
            )
        ) as batches:
            for part_number, table in enumerate(
                batches,
                start=1,
            ):
                enriched = enrich_metadata(
                    table=table,
                    source_system="postgres",
                    source_dataset=table_name,
                    batch_id=batch_id,
                    ingested_at=started_at,
                )

                content = serialize_parquet(
                    enriched,
                    compression=self.compression,
                )

                key = self.build_object_key(
                    table_name=table_name,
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
                    "Ingestion part persisted: "
                    "table=%s part=%d records=%d",
                    table_name,
                    part_number,
                    table.num_rows,
                )

        completed_at = datetime.now(UTC)

        manifest = build_manifest(
            batch_id=batch_id,
            source_system="postgres",
            source_dataset=table_name,
            extraction_mode=extraction_mode,
            started_at=started_at,
            completed_at=completed_at,
            record_count=total_records,
            files=files,
        )

        manifest["extraction_bounds"] = {
            "previous_watermark": (
                previous_watermark.isoformat()
                if previous_watermark is not None
                else None
            ),
            "lower_bound": (
                lower_bound.isoformat()
                if lower_bound is not None
                else None
            ),
            "upper_bound": (
                upper_bound.isoformat()
                if upper_bound is not None
                else None
            ),
        }

        manifest_result = (
            self.manifest_manager.save_manifest(
                manifest
            )
        )

        watermark_committed = False

        if (
            extraction_mode == "incremental"
            and upper_bound is not None
        ):
            self.watermark_manager.save_watermark(
                source_system="postgres",
                source_dataset=table_name,
                watermark_column=table_config[
                    "watermark_column"
                ],
                watermark_value=upper_bound,
                batch_id=batch_id,
            )

            watermark_committed = True

        logger.info(
            "Ingestion completed: "
            "table=%s batch=%s records=%d files=%d",
            table_name,
            batch_id,
            total_records,
            len(files),
        )

        return {
            "source_system": "postgres",
            "source_dataset": table_name,
            "batch_id": batch_id,
            "extraction_mode": extraction_mode,
            "record_count": total_records,
            "file_count": len(files),
            "manifest_key": manifest_result["key"],
            "watermark_committed": watermark_committed,
            "status": "SUCCESS",
        }

    def ingest_all(self) -> list[dict[str, Any]]:
        """Sequentially ingest all configured PostgreSQL tables."""

        require_source_transfer_authorization(
            self.config
        )

        results = []

        for table_name in self.source_config["tables"]:
            result = self.ingest_table(table_name)
            results.append(result)

        logger.info(
            "PostgreSQL ingestion completed: tables=%d",
            len(results),
        )

        return results