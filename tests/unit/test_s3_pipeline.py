"""Unit tests for the S3 ingestion pipeline."""

from datetime import UTC, datetime
from io import BytesIO
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from cdebite.common.exceptions import ExtractionError
from cdebite.ingestion.s3_pipeline import S3IngestionPipeline


@pytest.fixture
def config():
    return {
        "ingestion": {"allow_source_data_transfer": True},
        "destination": {
            "bucket": "test-destination",
            "raw_prefix": "raw",
            "manifest_prefix": "metadata/manifests",
            "encryption": "AES256",
        },
        "aws": {
            "source_profile": "test-source",
            "destination_profile": "test-destination",
            "region": "eu-central-1",
        },
        "sources": {
            "s3": {
                "enabled": True,
                "bucket": "test-source-bucket",
                "datasets": {
                    "app_events": {
                        "prefix": "cdebite/app_events/",
                        "primary_key": "event_id",
                        "extraction_mode": "incremental",
                    },
                    "driver_gps_pings": {
                        "prefix": "cdebite/driver_gps_pings/",
                        "primary_key": "ping_id",
                        "extraction_mode": "incremental",
                    },
                },
            }
        },
    }


@pytest.fixture
def parquet_bytes():
    buffer = BytesIO()
    pq.write_table(
        pa.table(
            {
                "event_id": ["E001", "E002"],
                "event_type": ["created", "updated"],
            }
        ),
        buffer,
        compression="snappy",
    )
    return buffer.getvalue()


@pytest.fixture
def source_object():
    return {
        "Key": "cdebite/app_events/year=2026/data.parquet",
        "ETag": '"source-etag"',
        "Size": 1024,
        "LastModified": datetime(2026, 12, 16, tzinfo=UTC),
    }


@pytest.fixture
def pipeline(config):
    with (
        patch("cdebite.ingestion.s3_pipeline.boto3.Session") as session,
        patch("cdebite.ingestion.s3_pipeline.S3Storage") as storage_class,
    ):
        instance = S3IngestionPipeline(config)

    instance.source_client = session.return_value.client.return_value
    instance.storage = storage_class.return_value
    instance.storage.object_exists.return_value = False
    instance.storage.upload_bytes.side_effect = (
        lambda **kwargs: {
            "bucket": "test-destination",
            "key": kwargs["key"],
            "size_bytes": len(kwargs["content"]),
            "etag": "destination-etag",
            "version_id": "destination-version",
        }
    )
    instance.manifest_manager = MagicMock()
    instance.manifest_manager.save_manifest.return_value = {
        "key": "metadata/manifests/s3/app_events/test.json"
    }
    instance.generate_batch_id = MagicMock(return_value="test-batch-001")

    return instance


def configure_listing(pipeline, objects):
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": objects}]
    pipeline.source_client.get_paginator.return_value = paginator


def configure_download(pipeline, content):
    body = MagicMock()
    body.read.return_value = content
    pipeline.source_client.get_object.return_value = {"Body": body}


def test_authorization_blocks_client_initialization(config):
    config["ingestion"]["allow_source_data_transfer"] = False

    with (
        patch("cdebite.ingestion.s3_pipeline.boto3.Session") as session,
        patch("cdebite.ingestion.s3_pipeline.S3Storage") as storage,
        pytest.raises(PermissionError, match="Source data transfer is disabled"),
    ):
        S3IngestionPipeline(config)

    session.assert_not_called()
    storage.assert_not_called()


def test_successful_ingestion(pipeline, source_object, parquet_bytes):
    configure_listing(pipeline, [source_object])
    configure_download(pipeline, parquet_bytes)

    result = pipeline.ingest_dataset("app_events")

    assert result["status"] == "SUCCESS"
    assert result["source_dataset"] == "app_events"
    assert result["record_count"] == 2
    assert result["file_count"] == 1
    assert result["skipped_file_count"] == 0

    upload = pipeline.storage.upload_bytes.call_args.kwargs
    assert upload["key"].startswith("raw/s3/app_events/year=2026/")
    assert upload["key"].endswith(".parquet")
    assert upload["content"] == parquet_bytes

    pipeline.manifest_manager.save_manifest.assert_called_once()
    manifest = pipeline.manifest_manager.save_manifest.call_args.args[0]
    assert manifest["record_count"] == 2
    assert manifest["file_count"] == 1
    assert manifest["files"][0]["source_key"] == source_object["Key"]


def test_existing_object_is_skipped_and_reconciled(
    pipeline,
    source_object,
    parquet_bytes,
):
    configure_listing(pipeline, [source_object])
    pipeline.storage.object_exists.return_value = True
    pipeline.storage.download_bytes.return_value = parquet_bytes

    result = pipeline.ingest_dataset("app_events")

    assert result["file_count"] == 1
    assert result["record_count"] == 2
    assert result["skipped_file_count"] == 1
    pipeline.storage.download_bytes.assert_called_once()
    pipeline.source_client.get_object.assert_not_called()
    pipeline.storage.upload_bytes.assert_not_called()
    pipeline.manifest_manager.save_manifest.assert_called_once()

    manifest = pipeline.manifest_manager.save_manifest.call_args.args[0]
    assert manifest["record_count"] == 2
    assert manifest["file_count"] == 1
    assert manifest["files"][0]["source_key"] == source_object["Key"]
    assert manifest["files"][0]["destination_key"].startswith(
        "raw/s3/app_events/"
    )


def test_changed_source_object_gets_different_destination_key(
    pipeline,
    source_object,
):
    first = pipeline.build_identity_token(source_object)

    changed = {
        **source_object,
        "ETag": '"changed-etag"',
        "Size": 2048,
    }
    second = pipeline.build_identity_token(changed)

    first_key = pipeline.build_object_key(
        "app_events",
        source_object["Key"],
        "cdebite/app_events/",
        first,
    )
    second_key = pipeline.build_object_key(
        "app_events",
        source_object["Key"],
        "cdebite/app_events/",
        second,
    )

    assert first != second
    assert first_key != second_key


def test_non_parquet_objects_are_ignored(pipeline):
    configure_listing(
        pipeline,
        [
            {
                "Key": "cdebite/app_events/readme.txt",
                "ETag": '"text"',
                "Size": 10,
            }
        ],
    )

    result = pipeline.ingest_dataset("app_events")

    assert result["file_count"] == 0
    assert result["record_count"] == 0
    pipeline.source_client.get_object.assert_not_called()


def test_empty_dataset_creates_manifest(pipeline):
    configure_listing(pipeline, [])

    result = pipeline.ingest_dataset("app_events")

    assert result["status"] == "SUCCESS"
    assert result["record_count"] == 0
    assert result["file_count"] == 0

    manifest = pipeline.manifest_manager.save_manifest.call_args.args[0]
    assert manifest["files"] == []
    assert manifest["record_count"] == 0


def test_unconfigured_dataset_is_rejected(pipeline):
    with pytest.raises(
        ExtractionError,
        match="Unconfigured S3 dataset",
    ):
        pipeline.ingest_dataset("unknown_dataset")

    pipeline.source_client.get_paginator.assert_not_called()


def test_non_incremental_dataset_is_rejected(pipeline):
    pipeline.source_config["datasets"]["app_events"][
        "extraction_mode"
    ] = "snapshot"

    with pytest.raises(
        ExtractionError,
        match="must use incremental extraction",
    ):
        pipeline.ingest_dataset("app_events")

    pipeline.source_client.get_paginator.assert_not_called()


def test_source_transfer_is_checked_before_ingestion(
    pipeline,
    source_object,
):
    pipeline.config["ingestion"]["allow_source_data_transfer"] = False

    with pytest.raises(PermissionError):
        pipeline.ingest_dataset("app_events")

    pipeline.source_client.get_paginator.assert_not_called()
    pipeline.storage.upload_bytes.assert_not_called()


def test_source_prefix_pagination(pipeline, source_object, parquet_bytes):
    first_page = {"Contents": [source_object]}
    second_object = {
        **source_object,
        "Key": "cdebite/app_events/year=2026/second.parquet",
        "ETag": '"second-etag"',
    }
    second_page = {"Contents": [second_object]}

    paginator = MagicMock()
    paginator.paginate.return_value = [first_page, second_page]
    pipeline.source_client.get_paginator.return_value = paginator
    configure_download(pipeline, parquet_bytes)

    result = pipeline.ingest_dataset("app_events")

    assert result["file_count"] == 2
    assert result["record_count"] == 4
    assert pipeline.storage.upload_bytes.call_count == 2


def test_disabled_s3_source_blocks_client_initialization(config):
    config["sources"]["s3"]["enabled"] = False

    with (
        patch("cdebite.ingestion.s3_pipeline.boto3.Session") as session,
        patch("cdebite.ingestion.s3_pipeline.S3Storage") as storage,
        pytest.raises(ExtractionError, match="S3 ingestion is disabled"),
    ):
        S3IngestionPipeline(config)

    session.assert_not_called()
    storage.assert_not_called()


def test_invalid_parquet_raises_extraction_error(
    pipeline,
    source_object,
):
    configure_listing(pipeline, [source_object])
    configure_download(pipeline, b"this is not a valid parquet file")

    with pytest.raises(
        ExtractionError,
        match="Unable to read source Parquet object",
    ):
        pipeline.ingest_dataset("app_events")

    pipeline.storage.upload_bytes.assert_not_called()


def test_batch_ids_are_unique(pipeline):
    first = S3IngestionPipeline.generate_batch_id()
    second = S3IngestionPipeline.generate_batch_id()

    assert first != second
    assert first.startswith(datetime.now(UTC).strftime("%Y%m%dT"))
    assert second.startswith(datetime.now(UTC).strftime("%Y%m%dT"))


def test_source_listing_failure_has_accurate_error(
    pipeline,
):
    pipeline.source_client.get_paginator.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Access denied"}},
        "ListObjectsV2",
    )

    with pytest.raises(
        ExtractionError,
        match="Unable to list source S3 objects",
    ):
        pipeline.ingest_dataset("app_events")

    pipeline.storage.upload_bytes.assert_not_called()


def test_existing_invalid_destination_object_fails_reconciliation(
    pipeline,
    source_object,
):
    configure_listing(pipeline, [source_object])
    pipeline.storage.object_exists.return_value = True
    pipeline.storage.download_bytes.return_value = b"invalid-parquet"

    with pytest.raises(
        ExtractionError,
        match="Unable to reconcile destination Parquet object",
    ):
        pipeline.ingest_dataset("app_events")

    pipeline.storage.upload_bytes.assert_not_called()
    pipeline.manifest_manager.save_manifest.assert_not_called()

def test_build_object_key_rejects_mismatched_prefix(pipeline):
    with pytest.raises(
        ExtractionError,
        match="outside its configured prefix",
    ):
        pipeline.build_object_key(
            "app_events",
            "cdebite/other_dataset/data.parquet",
            "cdebite/app_events/",
            "abc123",
        )


def test_build_object_key_rejects_path_traversal(pipeline):
    with pytest.raises(
        ExtractionError,
        match="Invalid source S3 object key",
    ):
        pipeline.build_object_key(
            "app_events",
            "cdebite/app_events/../other/data.parquet",
            "cdebite/app_events/",
            "abc123",
        )
