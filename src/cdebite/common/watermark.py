"""Incremental watermark management for CDEBite."""

import json
from datetime import UTC, datetime
from typing import Any

from cdebite.common.exceptions import StorageError, WatermarkError
from cdebite.common.logger import get_logger
from cdebite.common.storage import S3Storage

logger = get_logger(__name__)


def normalize_timestamp(value: datetime) -> datetime:
    """Normalize a timezone-aware timestamp to UTC."""

    if value.utcoffset() is None:
        raise WatermarkError(
            "Watermark timestamp must be timezone-aware"
        )

    return value.astimezone(UTC)


class WatermarkManager:
    """Manage timestamp-based incremental extraction state."""

    def __init__(
        self,
        storage: S3Storage,
        config: dict[str, Any],
    ) -> None:
        """Initialize the watermark manager."""

        self.storage = storage
        self.prefix = config["destination"][
            "watermark_prefix"
        ].strip("/")

    def build_key(
        self,
        source_system: str,
        source_dataset: str,
    ) -> str:
        """Construct the watermark object key."""

        return (
            f"{self.prefix}/"
            f"{source_system}/"
            f"{source_dataset}.json"
        )

    def get_watermark(
        self,
        source_system: str,
        source_dataset: str,
    ) -> datetime | None:
        """Retrieve the last successfully committed watermark."""

        key = self.build_key(
            source_system,
            source_dataset,
        )

        try:
            if not self.storage.object_exists(key):
                logger.info(
                    "No existing watermark: %s",
                    key,
                )
                return None

            content = self.storage.download_bytes(key)
            state = json.loads(content.decode("utf-8"))

        except (StorageError, ValueError) as exc:
            raise WatermarkError(
                f"Watermark retrieval failed: {key}"
            ) from exc

        if not isinstance(state, dict):
            raise WatermarkError(
                "Invalid watermark structure"
            )

        if (
            state.get("source_system") != source_system
            or state.get("source_dataset") != source_dataset
        ):
            raise WatermarkError(
                "Watermark source identity mismatch"
            )

        try:
            timestamp = datetime.fromisoformat(
                state["watermark_value"]
            )

        except (KeyError, TypeError, ValueError) as exc:
            raise WatermarkError(
                "Invalid watermark timestamp"
            ) from exc

        return normalize_timestamp(timestamp)

    def save_watermark(
        self,
        source_system: str,
        source_dataset: str,
        watermark_column: str,
        watermark_value: datetime,
        batch_id: str,
    ) -> dict[str, Any]:
        """Persist a successfully processed watermark."""

        watermark_value = normalize_timestamp(
            watermark_value
        )

        previous = self.get_watermark(
            source_system,
            source_dataset,
        )

        if (
            previous is not None
            and watermark_value < previous
        ):
            raise WatermarkError(
                "Watermark cannot move backwards"
            )

        key = self.build_key(
            source_system,
            source_dataset,
        )

        state = {
            "watermark_version": "1.0",
            "source_system": source_system,
            "source_dataset": source_dataset,
            "watermark_column": watermark_column,
            "watermark_value": (
                watermark_value.isoformat()
            ),
            "batch_id": batch_id,
            "updated_at": datetime.now(UTC).isoformat(),
        }

        try:
            content = json.dumps(
                state,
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
            raise WatermarkError(
                f"Watermark persistence failed: {key}"
            ) from exc

        logger.info(
            "Watermark saved: dataset=%s value=%s",
            source_dataset,
            watermark_value.isoformat(),
        )

        return result