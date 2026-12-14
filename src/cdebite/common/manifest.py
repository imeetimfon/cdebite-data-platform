"""Ingestion manifest management for CDEBite."""

import json
from datetime import UTC, datetime
from typing import Any

from cdebite.common.exceptions import ManifestError, StorageError
from cdebite.common.logger import get_logger
from cdebite.common.storage import S3Storage

logger = get_logger(__name__)


def build_manifest(
    batch_id: str,
    source_system: str,
    source_dataset: str,
    extraction_mode: str,
    started_at: datetime,
    completed_at: datetime,
    record_count: int,
    files: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build a manifest for a completed ingestion batch."""

    if extraction_mode not in {"incremental", "snapshot"}:
        raise ManifestError("Invalid extraction mode")

    if record_count < 0:
        raise ManifestError("Record count cannot be negative")

    if (
        started_at.utcoffset() is None
        or completed_at.utcoffset() is None
    ):
        raise ManifestError(
            "Manifest timestamps must be timezone-aware"
        )

    if completed_at < started_at:
        raise ManifestError(
            "Completion time cannot precede start time"
        )

    if record_count > 0 and not files:
        raise ManifestError(
            "Non-empty batches must contain uploaded files"
        )

    return {
        "manifest_version": "1.0",
        "batch_id": batch_id,
        "source_system": source_system,
        "source_dataset": source_dataset,
        "extraction_mode": extraction_mode,
        "started_at": started_at.astimezone(UTC).isoformat(),
        "completed_at": completed_at.astimezone(UTC).isoformat(),
        "record_count": record_count,
        "file_count": len(files),
        "files": files,
        "status": "SUCCESS",
    }


class ManifestManager:
    """Persist and retrieve ingestion manifests."""

    def __init__(
        self,
        storage: S3Storage,
        config: dict[str, Any],
    ) -> None:
        """Initialize the manifest manager."""

        self.storage = storage
        self.prefix = config["destination"][
            "manifest_prefix"
        ].strip("/")

    def build_key(
        self,
        source_system: str,
        source_dataset: str,
        batch_id: str,
    ) -> str:
        """Construct the destination manifest object key."""

        return (
            f"{self.prefix}/"
            f"{source_system}/"
            f"{source_dataset}/"
            f"{batch_id}.json"
        )

    def save_manifest(
        self,
        manifest: dict[str, Any],
    ) -> dict[str, Any]:
        """Serialize and upload an ingestion manifest."""

        key = self.build_key(
            manifest["source_system"],
            manifest["source_dataset"],
            manifest["batch_id"],
        )

        try:
            content = json.dumps(
                manifest,
                indent=2,
                sort_keys=True,
                allow_nan=False,
            ).encode("utf-8")

            result = self.storage.upload_bytes(
                key=key,
                content=content,
                content_type="application/json",
            )

        except (StorageError, TypeError, ValueError) as exc:
            raise ManifestError(
                f"Manifest upload failed: {key}"
            ) from exc

        logger.info(
            "Manifest saved: key=%s records=%d",
            key,
            manifest["record_count"],
        )

        return result

    def load_manifest(
        self,
        source_system: str,
        source_dataset: str,
        batch_id: str,
    ) -> dict[str, Any]:
        """Retrieve a previously saved manifest."""

        key = self.build_key(
            source_system,
            source_dataset,
            batch_id,
        )

        try:
            content = self.storage.download_bytes(key)
            manifest = json.loads(content.decode("utf-8"))

        except (StorageError, ValueError) as exc:
            raise ManifestError(
                f"Manifest retrieval failed: {key}"
            ) from exc

        if not isinstance(manifest, dict):
            raise ManifestError(
                "Manifest must contain a JSON object"
            )

        return manifest