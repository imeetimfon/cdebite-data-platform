"""Shared Amazon S3 storage utilities for CDEBite."""

from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.common.exceptions import StorageError
from cdebite.common.logger import get_logger

logger = get_logger(__name__)


class S3Storage:
    """Manage objects in the destination S3 data lake."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize the destination S3 client."""

        aws_config = config["aws"]
        destination = config["destination"]

        self.bucket = destination["bucket"]
        self.encryption = destination["encryption"]

        session = boto3.Session(
            profile_name=aws_config["destination_profile"],
            region_name=aws_config["region"],
        )

        self.client = session.client(
            "s3",
            config=Config(
                connect_timeout=15,
                read_timeout=60,
                retries={
                    "max_attempts": 3,
                    "mode": "standard",
                },
            ),
        )

    def upload_bytes(
        self,
        key: str,
        content: bytes,
        content_type: str = "application/octet-stream",
    ) -> dict[str, Any]:
        """Upload bytes to the destination data lake."""

        try:
            response = self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=content,
                ContentType=content_type,
                ServerSideEncryption=self.encryption,
            )

        except (ClientError, BotoCoreError) as exc:
            logger.exception("S3 upload failed: key=%s", key)
            raise StorageError(
                f"S3 upload failed: {key}: {exc}"
            ) from exc

        logger.info(
            "S3 object uploaded: key=%s bytes=%d",
            key,
            len(content),
        )

        return {
            "bucket": self.bucket,
            "key": key,
            "size_bytes": len(content),
            "etag": response.get("ETag", "").strip('"'),
            "version_id": response.get("VersionId"),
        }

    def download_bytes(self, key: str) -> bytes:
        """Retrieve an object as bytes."""

        try:
            response = self.client.get_object(
                Bucket=self.bucket,
                Key=key,
            )

            body = response["Body"]

            try:
                content = body.read()
            finally:
                body.close()

        except (ClientError, BotoCoreError) as exc:
            raise StorageError(
                f"S3 download failed: {key}"
            ) from exc

        logger.info(
            "S3 object downloaded: key=%s bytes=%d",
            key,
            len(content),
        )

        return content

    def object_exists(self, key: str) -> bool:
        """Check whether an object exists."""

        try:
            self.client.head_object(
                Bucket=self.bucket,
                Key=key,
            )

        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]

            if error_code in {"404", "NoSuchKey", "NotFound"}:
                return False

            raise StorageError(
                f"S3 object verification failed: {key}"
            ) from exc

        except BotoCoreError as exc:
            raise StorageError(
                f"S3 object verification failed: {key}"
            ) from exc

        return True