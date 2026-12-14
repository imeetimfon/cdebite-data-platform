"""Unit tests for CDEBite incremental watermark management."""

import json
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from cdebite.common.exceptions import StorageError, WatermarkError
from cdebite.common.watermark import (
    WatermarkManager,
    normalize_timestamp,
)


@pytest.fixture
def manager():
    """Initialize a watermark manager with mocked storage."""
    storage = MagicMock()

    config = {
        "destination": {
            "watermark_prefix": "metadata/watermarks",
        }
    }

    return WatermarkManager(storage, config)


@pytest.fixture
def sample_timestamp():
    """Provide a deterministic UTC timestamp."""
    return datetime(2026, 12, 12, 18, 0, tzinfo=UTC)


@pytest.fixture
def sample_state(sample_timestamp):
    """Provide a valid synthetic watermark state."""
    return {
        "watermark_version": "1.0",
        "source_system": "postgres",
        "source_dataset": "orders",
        "watermark_column": "updated_at",
        "watermark_value": sample_timestamp.isoformat(),
        "batch_id": "batch-001",
        "updated_at": sample_timestamp.isoformat(),
    }


def test_normalize_timestamp(sample_timestamp):
    """UTC timestamps should remain unchanged."""
    assert normalize_timestamp(sample_timestamp) == sample_timestamp


def test_non_utc_timestamp_conversion():
    """Timezone-aware timestamps should be converted to UTC."""
    timestamp = datetime(
        2026, 12, 12, 19, 0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    expected = datetime(
        2026, 12, 12, 18, 0, tzinfo=UTC
    )

    result = normalize_timestamp(timestamp)

    assert result == expected
    assert result.tzinfo == UTC


def test_naive_timestamp_rejected():
    """Timezone-naive timestamps should be rejected."""
    timestamp = datetime(2026, 12, 12, 18, 0)

    with pytest.raises(WatermarkError):
        normalize_timestamp(timestamp)


def test_build_watermark_key(manager):
    """Watermark keys should follow the configured structure."""
    key = manager.build_key("postgres", "orders")

    assert key == "metadata/watermarks/postgres/orders.json"


def test_initial_watermark(manager):
    """An absent watermark should return None."""
    manager.storage.object_exists.return_value = False

    assert manager.get_watermark("postgres", "orders") is None

    manager.storage.download_bytes.assert_not_called()


def test_get_existing_watermark(
    manager, sample_state, sample_timestamp
):
    """Existing watermark timestamps should be retrieved."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    result = manager.get_watermark("postgres", "orders")

    assert result == sample_timestamp


def test_save_initial_watermark(manager, sample_timestamp):
    """The initial watermark should be persisted correctly."""
    manager.storage.object_exists.return_value = False

    manager.save_watermark(
        source_system="postgres",
        source_dataset="orders",
        watermark_column="updated_at",
        watermark_value=sample_timestamp,
        batch_id="batch-001",
    )

    manager.storage.upload_bytes.assert_called_once()

    kwargs = manager.storage.upload_bytes.call_args.kwargs
    state = json.loads(kwargs["content"].decode("utf-8"))

    assert kwargs["key"] == (
        "metadata/watermarks/postgres/orders.json"
    )
    assert kwargs["content_type"] == "application/json"
    assert state["watermark_value"] == (
        sample_timestamp.isoformat()
    )
    assert state["batch_id"] == "batch-001"
    assert state["watermark_column"] == "updated_at"


def test_watermark_forward_movement(
    manager, sample_state, sample_timestamp
):
    """A newer watermark should be accepted."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    new_timestamp = sample_timestamp + timedelta(hours=1)

    manager.save_watermark(
        "postgres",
        "orders",
        "updated_at",
        new_timestamp,
        "batch-002",
    )

    kwargs = manager.storage.upload_bytes.call_args.kwargs
    state = json.loads(kwargs["content"].decode("utf-8"))

    assert state["watermark_value"] == new_timestamp.isoformat()


def test_watermark_backward_movement_rejected(
    manager, sample_state, sample_timestamp
):
    """Watermarks must not move backwards."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    older_timestamp = sample_timestamp - timedelta(hours=1)

    with pytest.raises(WatermarkError):
        manager.save_watermark(
            "postgres",
            "orders",
            "updated_at",
            older_timestamp,
            "batch-002",
        )

    manager.storage.upload_bytes.assert_not_called()


def test_equal_watermark_allowed(
    manager, sample_state, sample_timestamp
):
    """An unchanged watermark value should be accepted."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    manager.save_watermark(
        "postgres",
        "orders",
        "updated_at",
        sample_timestamp,
        "batch-001",
    )

    manager.storage.upload_bytes.assert_called_once()


def test_invalid_watermark_json(manager):
    """Malformed JSON should be rejected."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        b"invalid-json"
    )

    with pytest.raises(WatermarkError):
        manager.get_watermark("postgres", "orders")


def test_invalid_watermark_structure(manager):
    """Non-object JSON structures should be rejected."""
    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = b"[]"

    with pytest.raises(WatermarkError):
        manager.get_watermark("postgres", "orders")


def test_watermark_identity_mismatch(manager, sample_state):
    """A watermark belonging to another dataset must be rejected."""
    sample_state["source_dataset"] = "payments"

    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    with pytest.raises(WatermarkError):
        manager.get_watermark("postgres", "orders")


def test_invalid_watermark_timestamp(manager, sample_state):
    """Invalid timestamp values should be rejected."""
    sample_state["watermark_value"] = "invalid-timestamp"

    manager.storage.object_exists.return_value = True
    manager.storage.download_bytes.return_value = (
        json.dumps(sample_state).encode("utf-8")
    )

    with pytest.raises(WatermarkError):
        manager.get_watermark("postgres", "orders")


def test_watermark_retrieval_failure(manager):
    """Storage access failures should raise WatermarkError."""
    manager.storage.object_exists.side_effect = StorageError(
        "Synthetic retrieval failure"
    )

    with pytest.raises(WatermarkError):
        manager.get_watermark("postgres", "orders")


def test_watermark_persistence_failure(manager, sample_timestamp):
    """Failed watermark uploads should raise WatermarkError."""
    manager.storage.object_exists.return_value = False
    manager.storage.upload_bytes.side_effect = StorageError(
        "Synthetic upload failure"
    )

    with pytest.raises(WatermarkError):
        manager.save_watermark(
            "postgres",
            "orders",
            "updated_at",
            sample_timestamp,
            "batch-001",
        )