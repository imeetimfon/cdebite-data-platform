"""Incremental ingestion pipeline for source S3 Parquet datasets."""

import hashlib
import json
from datetime import UTC, datetime
from io import BytesIO
from pathlib import PurePosixPath
from typing import Any
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.common.config import require_source_transfer_authorization
from cdebite.common.exceptions import ExtractionError, StorageError
from cdebite.common.logger import get_logger
from cdebite.common.manifest import ManifestManager, build_manifest
from cdebite.common.storage import S3Storage

logger = get_logger(__name__)


class S3IngestionPipeline:
    """Copy source Parquet objects into the destination data lake."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize dependencies after checking transfer authorization."""

        require_source_transfer_authorization(config)

        self.config = config
        self.source_config = config["sources"]["s3"]

        if not self.source_config.get("enabled", False):
            raise ExtractionError("S3 ingestion is disabled")

        self.destination = config["destination"]
        self.raw_prefix = self.destination["raw_prefix"].strip("/")
        self.source_bucket = self.source_config["bucket"]

        aws_config = config["aws"]
        session = boto3.Session(
            profile_name=aws_config["source_profile"],
            region_name=aws_config["region"],
        )
        self.source_client = session.client(
            "s3",
            config=Config(
                connect_timeout=15,
                read_timeout=60,
                retries={"max_attempts": 3, "mode": "standard"},
            ),
        )

        self.storage = S3Storage(config)
        self.manifest_manager = ManifestManager(
            self.storage,
            config,
        )

    @staticmethod
    def generate_batch_id() -> str:
        """Generate a unique ingestion batch identifier."""

        return (
            datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            + "-"
            + uuid4().hex[:12]
        )

    @staticmethod
    def build_identity_token(obj: dict[str, Any]) -> str:
        """Build a stable token for a particular source object state."""

        last_modified = obj.get("LastModified")
        if isinstance(last_modified, datetime):
            last_modified = last_modified.astimezone(
                UTC
            ).isoformat()

        identity = {
            "etag": obj.get("ETag", "").strip('"'),
            "size": obj.get("Size", 0),
            "last_modified": last_modified,
        }
        canonical = json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    def build_object_key(
        self,
        dataset_name: str,
        source_key: str,
        source_prefix: str,
        identity_token: str,
    ) -> str:
        """Preserve source partitions and add the object identity token."""

        if not source_prefix or not source_key.startswith(source_prefix):
            raise ExtractionError("Source S3 object is outside its configured prefix")

        relative_key = source_key[len(source_prefix):].lstrip("/")
        path = PurePosixPath(relative_key)

        if (
            not relative_key
            or path.is_absolute()
            or ".." in path.parts
        ):
            raise ExtractionError("Invalid source S3 object key")

        filename = f"{path.stem}__{identity_token}{path.suffix}"
        destination_key = (
            PurePosixPath(self.raw_prefix)
            / "s3"
            / dataset_name
            / path.parent
            / filename
        )
        return str(destination_key)

    def _list_objects(self, prefix: str):
        """Yield source objects under a prefix, handling pagination."""

        try:
            paginator = self.source_client.get_paginator(
                "list_objects_v2"
            )
            for page in paginator.paginate(
                Bucket=self.source_bucket,
                Prefix=prefix,
            ):
                yield from page.get("Contents", [])

        except (ClientError, BotoCoreError) as exc:
            raise ExtractionError(
                f"Unable to list source S3 objects: {prefix}"
            ) from exc

    def _read_parquet(self, source_key: str) -> tuple[bytes, int]:
        """Download a source object and read its Parquet row count."""

        try:
            response = self.source_client.get_object(
                Bucket=self.source_bucket,
                Key=source_key,
            )
            body = response["Body"]
            try:
                content = body.read()
            finally:
                body.close()

            metadata = pq.ParquetFile(
                BytesIO(content)
            ).metadata

            return content, metadata.num_rows

        except (
            ClientError,
            BotoCoreError,
            KeyError,
            OSError,
            ValueError,
            pa.ArrowException,
        ) as exc:
            raise ExtractionError(
                f"Unable to read source Parquet object: {source_key}"
            ) from exc

    def ingest_dataset(
        self,
        dataset_name: str,
    ) -> dict[str, Any]:
        """Ingest new or changed Parquet objects for one dataset."""

        require_source_transfer_authorization(self.config)

        datasets = self.source_config.get("datasets", {})
        if dataset_name not in datasets:
            raise ExtractionError(
                f"Unconfigured S3 dataset: {dataset_name}"
            )

        dataset = datasets[dataset_name]
        if dataset.get("extraction_mode") != "incremental":
            raise ExtractionError(
                f"S3 dataset must use incremental extraction: {dataset_name}"
            )

        source_prefix = dataset["prefix"]
        started_at = datetime.now(UTC)
        batch_id = self.generate_batch_id()
        files: list[dict[str, Any]] = []
        skipped_count = 0
        record_count = 0

        for obj in self._list_objects(source_prefix):
            source_key = obj["Key"]

            if source_key.endswith("/") or not source_key.lower().endswith(
                ".parquet"
            ):
                continue

            identity_token = self.build_identity_token(obj)
            destination_key = self.build_object_key(
                dataset_name,
                source_key,
                source_prefix,
                identity_token,
            )

            if self.storage.object_exists(destination_key):
                try:
                    content = self.storage.download_bytes(destination_key)
                    row_count = pq.ParquetFile(
                        BytesIO(content)
                    ).metadata.num_rows
                except (
                    StorageError,
                    OSError,
                    ValueError,
                    pa.ArrowException,
                ) as exc:
                    raise ExtractionError(
                        f"Unable to reconcile destination Parquet object: "
                        f"{destination_key}"
                    ) from exc

                skipped_count += 1
                destination_metadata = {
                    "destination_etag": None,
                    "destination_version_id": None,
                }
            else:
                content, row_count = self._read_parquet(source_key)

                upload = self.storage.upload_bytes(
                    key=destination_key,
                    content=content,
                    content_type="application/vnd.apache.parquet",
                )
                destination_metadata = {
                    "destination_etag": upload.get("etag"),
                    "destination_version_id": upload.get("version_id"),
                }

            files.append(
                {
                    "source_key": source_key,
                    "destination_key": destination_key,
                    "record_count": row_count,
                    "size_bytes": obj.get("Size", len(content)),
                    "source_etag": obj.get("ETag", "").strip('"'),
                    "source_last_modified": (
                        obj["LastModified"].astimezone(UTC).isoformat()
                        if isinstance(obj.get("LastModified"), datetime)
                        else None
                    ),
                    **destination_metadata,
                }
            )
            record_count += row_count


        completed_at = datetime.now(UTC)
        manifest = build_manifest(
            batch_id=batch_id,
            source_system="s3",
            source_dataset=dataset_name,
            extraction_mode="incremental",
            started_at=started_at,
            completed_at=completed_at,
            record_count=record_count,
            files=files,
        )
        manifest["skipped_file_count"] = skipped_count
        manifest["source_bucket"] = self.source_bucket
        self.manifest_manager.save_manifest(manifest)

        result = {
            "status": "SUCCESS",
            "source_system": "s3",
            "source_dataset": dataset_name,
            "extraction_mode": "incremental",
            "record_count": record_count,
            "file_count": len(files),
            "skipped_file_count": skipped_count,
            "batch_id": batch_id,
            "manifest": manifest,
        }

        logger.info(
            "S3 ingestion completed: dataset=%s files=%d skipped=%d rows=%d",
            dataset_name,
            len(files),
            skipped_count,
            record_count,
        )
        return result

    def ingest_all(self) -> list[dict[str, Any]]:
        """Ingest every configured S3 dataset."""

        results = []
        for dataset_name in self.source_config.get("datasets", {}):
            results.append(self.ingest_dataset(dataset_name))
        return results
