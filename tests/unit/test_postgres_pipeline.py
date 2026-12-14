"""Unit tests for the integrated PostgreSQL ingestion pipeline."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from cdebite.common.exceptions import (
    ExtractionError,
    ManifestError,
    StorageError,
    WatermarkError,
)
from cdebite.common.parquet import deserialize_parquet
from cdebite.ingestion.postgres_pipeline import (
    PostgresIngestionPipeline,
)


@pytest.fixture
def config():
    """Provide synthetic pipeline configuration."""
    return {
        "ingestion": {
            "allow_source_data_transfer": True,
        },
        "destination": {
            "raw_prefix": "raw",
            "compression": "snappy",
            "manifest_prefix": "metadata/manifests",
            "watermark_prefix": "metadata/watermarks",
        },
        "sources": {
            "postgres": {
                "tables": {
                    "orders": {
                        "primary_key": "order_id",
                        "extraction_mode": "incremental",
                        "watermark_column": "updated_at",
                    },
                    "couriers": {
                        "primary_key": "courier_id",
                        "extraction_mode": "snapshot",
                    },
                }
            }
        },
    }


@pytest.fixture
def sample_table():
    """Provide synthetic Arrow records."""
    schema = pa.schema(
        [
            pa.field(
                "order_id",
                pa.string(),
                nullable=False,
            ),
            pa.field(
                "total_amount",
                pa.decimal128(10, 2),
                nullable=False,
            ),
            pa.field(
                "updated_at",
                pa.timestamp("us", tz="UTC"),
                nullable=False,
            ),
        ]
    )

    return pa.Table.from_pylist(
        [
            {
                "order_id": "order-001",
                "total_amount": Decimal("12500.75"),
                "updated_at": datetime(
                    2026, 12, 12, 18, 0, tzinfo=UTC
                ),
            },
            {
                "order_id": "order-002",
                "total_amount": Decimal("8750.50"),
                "updated_at": datetime(
                    2026, 12, 12, 18, 1, tzinfo=UTC
                ),
            },
        ],
        schema=schema,
    )


@pytest.fixture
def pipeline(config, sample_table):
    """Initialize pipeline with mocked external dependencies."""

    with (
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresExtractor"
        ),
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresBatchExtractor"
        ),
        patch(
            "cdebite.ingestion.postgres_pipeline.S3Storage"
        ),
    ):
        instance = PostgresIngestionPipeline(config)

    instance.generate_batch_id = MagicMock(
        return_value="validation-batch-001"
    )

    instance.batch_extractor.extract_batches.side_effect = (
        lambda **kwargs: (table for table in [sample_table])
    )

    instance.storage.upload_bytes.side_effect = (
        lambda **kwargs: {
            "bucket": "test-cdebite-bucket",
            "key": kwargs["key"],
            "size_bytes": len(kwargs["content"]),
            "etag": "test-etag",
            "version_id": "version-001",
        }
    )

    instance.manifest_manager = MagicMock()
    instance.manifest_manager.save_manifest.return_value = {
        "key": (
            "metadata/manifests/postgres/orders/"
            "validation-batch-001.json"
        )
    }

    instance.watermark_manager = MagicMock()
    instance.watermark_manager.get_watermark.return_value = None

    return instance


def test_batch_id_generation(config):
    """Generated batch identifiers should be unique."""

    with (
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresExtractor"
        ),
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresBatchExtractor"
        ),
        patch(
            "cdebite.ingestion.postgres_pipeline.S3Storage"
        ),
    ):
        instance = PostgresIngestionPipeline(config)

    first = instance.generate_batch_id()
    second = instance.generate_batch_id()

    assert first != second
    assert len(first) == 29
    assert len(second) == 29


def test_object_key_generation(pipeline):
    """Object keys should follow the raw partition structure."""

    timestamp = datetime(
        2026, 12, 12, 18, 0, tzinfo=UTC
    )

    key = pipeline.build_object_key(
        "orders",
        "batch-001",
        timestamp,
        1,
    )

    assert key == (
        "raw/postgres/orders/"
        "ingestion_date=2026-12-12/"
        "batch_id=batch-001/"
        "part-00001.parquet"
    )


def test_successful_incremental_ingestion(pipeline):
    """Successful incremental ingestion should commit a watermark."""

    result = pipeline.ingest_table("orders")

    assert result["status"] == "SUCCESS"
    assert result["source_system"] == "postgres"
    assert result["source_dataset"] == "orders"
    assert result["record_count"] == 2
    assert result["file_count"] == 1
    assert result["watermark_committed"] is True

    pipeline.storage.upload_bytes.assert_called_once()

    pipeline.manifest_manager.save_manifest.assert_called_once()

    pipeline.watermark_manager.save_watermark.assert_called_once()


def test_successful_snapshot_ingestion(pipeline):
    """Snapshot ingestion must not advance a watermark."""

    result = pipeline.ingest_table("couriers")

    assert result["status"] == "SUCCESS"
    assert result["extraction_mode"] == "snapshot"
    assert result["watermark_committed"] is False

    pipeline.watermark_manager.get_watermark.assert_not_called()

    pipeline.watermark_manager.save_watermark.assert_not_called()


def test_metadata_enrichment(pipeline):
    """Uploaded Parquet files should contain ingestion metadata."""

    pipeline.ingest_table("orders")

    kwargs = pipeline.storage.upload_bytes.call_args.kwargs

    table = deserialize_parquet(kwargs["content"])

    assert table.num_rows == 2
    assert table.num_columns == 7

    assert "_source_system" in table.column_names
    assert "_source_dataset" in table.column_names
    assert "_ingested_at" in table.column_names
    assert "_batch_id" in table.column_names

    assert table["_source_system"][0].as_py() == "postgres"

    assert table["_source_dataset"][0].as_py() == "orders"

    assert table["_batch_id"][0].as_py() == (
        "validation-batch-001"
    )


def test_manifest_record_reconciliation(pipeline):
    """Manifest counts should match persisted records and files."""

    pipeline.ingest_table("orders")

    manifest = (
        pipeline.manifest_manager.save_manifest
        .call_args.args[0]
    )

    assert manifest["record_count"] == 2
    assert manifest["file_count"] == 1
    assert manifest["status"] == "SUCCESS"

    assert sum(
        item["record_count"]
        for item in manifest["files"]
    ) == manifest["record_count"]


def test_multiple_batch_ingestion(pipeline, sample_table):
    """Multiple extraction batches should create multiple files."""

    pipeline.batch_extractor.extract_batches.side_effect = (
        lambda **kwargs: (
            table for table in [sample_table, sample_table]
        )
    )

    result = pipeline.ingest_table("orders")

    assert result["record_count"] == 4
    assert result["file_count"] == 2

    calls = pipeline.storage.upload_bytes.call_args_list

    assert calls[0].kwargs["key"].endswith(
        "part-00001.parquet"
    )

    assert calls[1].kwargs["key"].endswith(
        "part-00002.parquet"
    )


def test_empty_incremental_ingestion(pipeline):
    """Empty batches should produce a manifest without raw files."""

    pipeline.batch_extractor.extract_batches.side_effect = (
        lambda **kwargs: (table for table in [])
    )

    result = pipeline.ingest_table("orders")

    assert result["record_count"] == 0
    assert result["file_count"] == 0
    assert result["watermark_committed"] is True

    pipeline.storage.upload_bytes.assert_not_called()

    pipeline.manifest_manager.save_manifest.assert_called_once()

    pipeline.watermark_manager.save_watermark.assert_called_once()


def test_incremental_lookback_window(pipeline):
    """Incremental ingestion should apply a five-minute lookback."""

    previous = datetime(
        2026, 12, 12, 17, 0, tzinfo=UTC
    )

    pipeline.watermark_manager.get_watermark.return_value = (
        previous
    )

    pipeline.ingest_table("orders")

    kwargs = (
        pipeline.batch_extractor.extract_batches
        .call_args.kwargs
    )

    assert kwargs["lower_bound"] == (
        previous - timedelta(minutes=5)
    )

    assert kwargs["upper_bound"] > previous


def test_manifest_before_watermark(pipeline):
    """Manifest persistence must precede watermark advancement."""

    operations = []

    def save_manifest(manifest):
        operations.append("manifest")

        return {
            "key": "metadata/manifests/test.json"
        }

    def save_watermark(**kwargs):
        operations.append("watermark")

        return {}

    pipeline.manifest_manager.save_manifest.side_effect = (
        save_manifest
    )

    pipeline.watermark_manager.save_watermark.side_effect = (
        save_watermark
    )

    pipeline.ingest_table("orders")

    assert operations == [
        "manifest",
        "watermark",
    ]


def test_extraction_failure(pipeline):
    """Extraction failures must prevent state advancement."""

    pipeline.batch_extractor.extract_batches.side_effect = (
        ExtractionError("Synthetic extraction failure")
    )

    with pytest.raises(ExtractionError):
        pipeline.ingest_table("orders")

    pipeline.storage.upload_bytes.assert_not_called()

    pipeline.manifest_manager.save_manifest.assert_not_called()

    pipeline.watermark_manager.save_watermark.assert_not_called()


def test_upload_failure(pipeline):
    """Failed data uploads must prevent successful manifests."""

    pipeline.storage.upload_bytes.side_effect = StorageError(
        "Synthetic S3 upload failure"
    )

    with pytest.raises(StorageError):
        pipeline.ingest_table("orders")

    pipeline.manifest_manager.save_manifest.assert_not_called()

    pipeline.watermark_manager.save_watermark.assert_not_called()


def test_manifest_failure(pipeline):
    """Failed manifests must prevent watermark advancement."""

    pipeline.manifest_manager.save_manifest.side_effect = (
        ManifestError("Synthetic manifest failure")
    )

    with pytest.raises(ManifestError):
        pipeline.ingest_table("orders")

    pipeline.storage.upload_bytes.assert_called_once()

    pipeline.watermark_manager.save_watermark.assert_not_called()


def test_watermark_failure(pipeline):
    """Watermark failures must propagate after manifest persistence."""

    pipeline.watermark_manager.save_watermark.side_effect = (
        WatermarkError("Synthetic watermark failure")
    )

    with pytest.raises(WatermarkError):
        pipeline.ingest_table("orders")

    pipeline.storage.upload_bytes.assert_called_once()

    pipeline.manifest_manager.save_manifest.assert_called_once()


def test_unauthorized_ingestion(pipeline):
    """Unauthorized ingestion must be prevented."""

    pipeline.config["ingestion"][
        "allow_source_data_transfer"
    ] = False

    with pytest.raises(PermissionError):
        pipeline.ingest_table("orders")

    pipeline.batch_extractor.extract_batches.assert_not_called()

    pipeline.storage.upload_bytes.assert_not_called()

    pipeline.manifest_manager.save_manifest.assert_not_called()

    pipeline.watermark_manager.save_watermark.assert_not_called()


def test_unconfigured_table(pipeline):
    """Unconfigured source tables should be rejected."""

    with pytest.raises(ExtractionError):
        pipeline.ingest_table("unknown_table")


def test_invalid_extraction_mode(pipeline):
    """Unsupported extraction modes should be rejected."""

    pipeline.source_config["tables"]["orders"][
        "extraction_mode"
    ] = "invalid"

    with pytest.raises(ExtractionError):
        pipeline.ingest_table("orders")


def test_ingest_all_tables(pipeline):
    """Configured tables should be processed sequentially."""

    pipeline.ingest_table = MagicMock(
        side_effect=[
            {
                "source_dataset": "orders",
                "status": "SUCCESS",
            },
            {
                "source_dataset": "couriers",
                "status": "SUCCESS",
            },
        ]
    )

    results = pipeline.ingest_all()

    assert len(results) == 2
    assert results[0]["source_dataset"] == "orders"
    assert results[1]["source_dataset"] == "couriers"

    assert pipeline.ingest_table.call_count == 2