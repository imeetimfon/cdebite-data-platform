"""Unit tests for Parquet serialization and metadata enrichment."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pyarrow as pa
import pytest

from cdebite.common.exceptions import (
    SchemaValidationError,
    SerializationError,
)
from cdebite.common.parquet import (
    METADATA_COLUMNS,
    deserialize_parquet,
    enrich_metadata,
    serialize_parquet,
)


@pytest.fixture
def sample_table():
    """Create a synthetic Arrow table."""
    return pa.table({
        "order_id": ["ORD-001", "ORD-002", "ORD-003"],
        "amount": pa.array(
            [
                Decimal("1500.50"),
                Decimal("2750.75"),
                Decimal("3200.25"),
            ],
            type=pa.decimal128(10, 2),
        ),
    })


@pytest.fixture
def ingestion_timestamp():
    """Provide a deterministic UTC timestamp."""
    return datetime(2026, 12, 11, 4, 0, tzinfo=UTC)


def test_metadata_enrichment(sample_table, ingestion_timestamp):
    """Metadata enrichment should preserve original records."""
    result = enrich_metadata(
        sample_table,
        "postgres",
        "orders",
        "batch-001",
        ingestion_timestamp,
    )

    assert result.num_rows == sample_table.num_rows
    assert result.num_columns == sample_table.num_columns + 4
    assert all(
        column in result.column_names
        for column in METADATA_COLUMNS
    )
    assert result.select(sample_table.column_names).equals(
        sample_table
    )


def test_metadata_values(sample_table, ingestion_timestamp):
    """Metadata values should be consistent across the batch."""
    result = enrich_metadata(
        sample_table,
        "postgres",
        "orders",
        "batch-001",
        ingestion_timestamp,
    )

    assert result["_source_system"].to_pylist() == ["postgres"] * 3
    assert result["_source_dataset"].to_pylist() == ["orders"] * 3
    assert result["_batch_id"].to_pylist() == ["batch-001"] * 3
    assert result["_ingested_at"].to_pylist() == [
        ingestion_timestamp
    ] * 3


def test_utc_conversion(sample_table):
    """Non-UTC timestamps should be normalized to UTC."""
    timestamp = datetime(
        2026, 12, 11, 5, 0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    result = enrich_metadata(
        sample_table,
        "postgres",
        "orders",
        "batch-001",
        timestamp,
    )

    assert result["_ingested_at"][0].as_py() == datetime(
        2026, 12, 11, 4, 0, tzinfo=UTC
    )

    assert result.schema.field("_ingested_at").type == (
        pa.timestamp("us", tz="UTC")
    )


def test_naive_timestamp_rejected(sample_table):
    """Timezone-naive ingestion timestamps should be rejected."""
    timestamp = datetime(2026, 12, 11, 4, 0)

    with pytest.raises(SchemaValidationError):
        enrich_metadata(
            sample_table,
            "postgres",
            "orders",
            "batch-001",
            timestamp,
        )


def test_metadata_column_conflict(ingestion_timestamp):
    """Existing metadata columns should not be overwritten."""
    table = pa.table({
        "id": [1],
        "_batch_id": ["existing-batch"],
    })

    with pytest.raises(SchemaValidationError):
        enrich_metadata(
            table,
            "postgres",
            "orders",
            "batch-001",
            ingestion_timestamp,
        )


def test_parquet_round_trip(sample_table):
    """Serialization should preserve the original Arrow table."""
    content = serialize_parquet(sample_table)
    restored = deserialize_parquet(content)

    assert isinstance(content, bytes)
    assert len(content) > 0
    assert restored.equals(sample_table)


def test_decimal_precision(sample_table):
    """Decimal values and their precision should be preserved."""
    restored = deserialize_parquet(
        serialize_parquet(sample_table)
    )

    assert restored.schema.field("amount").type == (
        pa.decimal128(10, 2)
    )

    assert restored["amount"].to_pylist() == [
        Decimal("1500.50"),
        Decimal("2750.75"),
        Decimal("3200.25"),
    ]


def test_corrupted_parquet_rejected():
    """Invalid Parquet content should raise SerializationError."""
    with pytest.raises(SerializationError):
        deserialize_parquet(b"invalid-parquet-content")


def test_invalid_compression_rejected(sample_table):
    """Unsupported compression should raise SerializationError."""
    with pytest.raises(SerializationError):
        serialize_parquet(
            sample_table,
            compression="invalid-codec",
        )


def test_empty_dataset(sample_table, ingestion_timestamp):
    """Empty datasets should retain their schema."""
    empty_table = sample_table.slice(0, 0)

    enriched = enrich_metadata(
        empty_table,
        "postgres",
        "orders",
        "batch-001",
        ingestion_timestamp,
    )

    restored = deserialize_parquet(
        serialize_parquet(enriched)
    )

    assert restored.num_rows == 0
    assert restored.num_columns == 6
    assert restored.schema == enriched.schema
    assert restored.equals(enriched)