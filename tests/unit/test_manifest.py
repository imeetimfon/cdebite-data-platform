"""Unit tests for CDEBite ingestion manifest management."""

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from cdebite.common.exceptions import ManifestError, StorageError
from cdebite.common.manifest import ManifestManager, build_manifest


@pytest.fixture
def manifest_inputs():
    """Provide valid synthetic manifest inputs."""
    return {
        "batch_id": "batch-001",
        "source_system": "postgres",
        "source_dataset": "orders",
        "extraction_mode": "incremental",
        "started_at": datetime(
            2026, 12, 12, 18, 0, tzinfo=UTC
        ),
        "completed_at": datetime(
            2026, 12, 12, 18, 1, tzinfo=UTC
        ),
        "record_count": 3,
        "files": [
            {
                "bucket": "test-cdebite-bucket",
                "key": "raw/postgres/orders/data.parquet",
                "size_bytes": 1999,
                "record_count": 3,
            }
        ],
    }


@pytest.fixture
def sample_manifest(manifest_inputs):
    """Generate a valid ingestion manifest."""
    return build_manifest(**manifest_inputs)


@pytest.fixture
def manager():
    """Initialize a manifest manager with mocked storage."""
    storage = MagicMock()

    config = {
        "destination": {
            "manifest_prefix": "metadata/manifests",
        }
    }

    return ManifestManager(storage, config)


def test_build_manifest(sample_manifest):
    """A valid manifest should contain expected metadata."""
    assert sample_manifest["manifest_version"] == "1.0"
    assert sample_manifest["batch_id"] == "batch-001"
    assert sample_manifest["source_system"] == "postgres"
    assert sample_manifest["source_dataset"] == "orders"
    assert sample_manifest["record_count"] == 3
    assert sample_manifest["file_count"] == 1
    assert sample_manifest["status"] == "SUCCESS"


def test_invalid_extraction_mode(manifest_inputs):
    """Unsupported extraction modes should be rejected."""
    manifest_inputs["extraction_mode"] = "invalid"

    with pytest.raises(ManifestError):
        build_manifest(**manifest_inputs)


def test_negative_record_count(manifest_inputs):
    """Negative record counts should be rejected."""
    manifest_inputs["record_count"] = -1

    with pytest.raises(ManifestError):
        build_manifest(**manifest_inputs)


def test_naive_timestamp(manifest_inputs):
    """Timezone-naive timestamps should be rejected."""
    manifest_inputs["started_at"] = datetime(
        2026, 12, 12, 18, 0
    )

    with pytest.raises(ManifestError):
        build_manifest(**manifest_inputs)


def test_invalid_completion_time(manifest_inputs):
    """Completion time must not precede start time."""
    manifest_inputs["completed_at"] = datetime(
        2026, 12, 12, 17, 0, tzinfo=UTC
    )

    with pytest.raises(ManifestError):
        build_manifest(**manifest_inputs)


def test_nonempty_batch_without_files(manifest_inputs):
    """Non-empty batches must reference uploaded files."""
    manifest_inputs["files"] = []

    with pytest.raises(ManifestError):
        build_manifest(**manifest_inputs)


def test_empty_batch(manifest_inputs):
    """Zero-record incremental batches should be supported."""
    manifest_inputs["record_count"] = 0
    manifest_inputs["files"] = []

    manifest = build_manifest(**manifest_inputs)

    assert manifest["record_count"] == 0
    assert manifest["file_count"] == 0
    assert manifest["status"] == "SUCCESS"


def test_build_manifest_key(manager):
    """Manifest keys should follow the configured S3 structure."""
    key = manager.build_key(
        "postgres",
        "orders",
        "batch-001",
    )

    assert key == (
        "metadata/manifests/postgres/orders/batch-001.json"
    )


def test_save_manifest(manager, sample_manifest):
    """Saving a manifest should upload valid JSON."""
    manager.storage.upload_bytes.return_value = {
        "key": (
            "metadata/manifests/postgres/orders/batch-001.json"
        )
    }

    result = manager.save_manifest(sample_manifest)

    manager.storage.upload_bytes.assert_called_once()

    kwargs = manager.storage.upload_bytes.call_args.kwargs

    assert kwargs["content_type"] == "application/json"
    assert kwargs["key"] == result["key"]

    restored = json.loads(kwargs["content"].decode("utf-8"))

    assert restored == sample_manifest


def test_load_manifest(manager, sample_manifest):
    """A stored manifest should be reconstructed correctly."""
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_manifest).encode("utf-8")
    )

    result = manager.load_manifest(
        "postgres",
        "orders",
        "batch-001",
    )

    assert result == sample_manifest

    manager.storage.download_bytes.assert_called_once_with(
        "metadata/manifests/postgres/orders/batch-001.json"
    )


def test_manifest_upload_failure(manager, sample_manifest):
    """Storage upload failures should raise ManifestError."""
    manager.storage.upload_bytes.side_effect = StorageError(
        "Synthetic upload failure"
    )

    with pytest.raises(ManifestError):
        manager.save_manifest(sample_manifest)


def test_manifest_download_failure(manager):
    """Storage download failures should raise ManifestError."""
    manager.storage.download_bytes.side_effect = StorageError(
        "Synthetic download failure"
    )

    with pytest.raises(ManifestError):
        manager.load_manifest(
            "postgres",
            "orders",
            "batch-001",
        )


def test_invalid_manifest_json(manager):
    """Corrupted manifest content should be rejected."""
    manager.storage.download_bytes.return_value = (
        b"invalid-json-content"
    )

    with pytest.raises(ManifestError):
        manager.load_manifest(
            "postgres",
            "orders",
            "batch-001",
        )


def test_invalid_manifest_structure(manager):
    """A JSON value other than an object should be rejected."""
    manager.storage.download_bytes.return_value = b"[]"

    with pytest.raises(ManifestError):
        manager.load_manifest(
            "postgres",
            "orders",
            "batch-001",
        )