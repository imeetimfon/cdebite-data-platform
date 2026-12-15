"""Unit tests for the Google Sheets ingestion pipeline."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from cdebite.common.exceptions import (
    ExtractionError,
    StorageError,
)
from cdebite.common.parquet import deserialize_parquet
from cdebite.ingestion.google_sheets_pipeline import (
    GoogleSheetsIngestionPipeline,
)


@pytest.fixture
def config():
    """Provide synthetic Google Sheets pipeline configuration."""

    return {
        "ingestion": {
            "allow_source_data_transfer": True,
        },
        "destination": {
            "bucket": "test-cdebite-bucket",
            "raw_prefix": "raw",
            "compression": "snappy",
            "manifest_prefix": "metadata/manifests",
            "encryption": "AES256",
        },
        "aws": {
            "destination_profile": "test-profile",
            "region": "eu-central-1",
        },
        "sources": {
            "google_sheets": {
                "credentials_path": "/mock/service-account.json",
                "datasets": {
                    "support_refunds_disputes": {
                        "spreadsheet_id": "mock-spreadsheet-id",
                        "worksheet": "Sheet1",
                        "primary_key": "ticket_id",
                        "extraction_mode": "snapshot",
                    },
                    "restaurant_commission_contracts": {
                        "spreadsheet_id": "mock-contracts-id",
                        "worksheet": "Sheet1",
                        "primary_key": "contract_id",
                        "extraction_mode": "snapshot",
                    },
                },
            }
        },
    }


@pytest.fixture
def sample_table():
    """Provide synthetic Google Sheets records."""

    return pa.table(
        {
            "ticket_id": ["T001", "T002"],
            "status": ["open", "closed"],
            "amount": ["2500", "3000"],
        }
    )


@pytest.fixture
def pipeline(config, sample_table):
    """Initialize the pipeline with mocked external dependencies."""

    with (
        patch(
            "cdebite.ingestion.google_sheets_pipeline.GoogleSheetsExtractor"
        ),
        patch(
            "cdebite.ingestion.google_sheets_pipeline.S3Storage"
        ),
    ):
        instance = GoogleSheetsIngestionPipeline(config)

    instance.generate_batch_id = MagicMock(
        return_value="validation-batch-001"
    )

    instance.extractor.extract_batches.side_effect = (
        lambda dataset_name: iter([sample_table])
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
            "metadata/manifests/google_sheets/"
            "support_refunds_disputes/"
            "validation-batch-001.json"
        )
    }

    return instance


def test_batch_id_generation(config):
    """Generated batch identifiers should be unique."""

    with (
        patch(
            "cdebite.ingestion.google_sheets_pipeline.GoogleSheetsExtractor"
        ),
        patch(
            "cdebite.ingestion.google_sheets_pipeline.S3Storage"
        ),
    ):
        pipeline = GoogleSheetsIngestionPipeline(config)

    first = pipeline.generate_batch_id()
    second = pipeline.generate_batch_id()

    assert first != second
    assert len(first) == 29
    assert len(second) == 29


def test_object_key_generation(pipeline):
    """Object keys should follow the raw partition structure."""

    timestamp = datetime(
        2026, 12, 15, 10, 0, tzinfo=UTC
    )

    key = pipeline.build_object_key(
        dataset_name="support_refunds_disputes",
        batch_id="batch-001",
        ingested_at=timestamp,
        part_number=1,
    )

    assert key == (
        "raw/google_sheets/support_refunds_disputes/"
        "ingestion_date=2026-12-15/"
        "batch_id=batch-001/"
        "part-00001.parquet"
    )


def test_successful_snapshot_ingestion(pipeline):
    """Successful ingestion should create files and a manifest."""

    result = pipeline.ingest_dataset(
        "support_refunds_disputes"
    )

    assert result["status"] == "SUCCESS"
    assert result["source_system"] == "google_sheets"
    assert result["source_dataset"] == "support_refunds_disputes"
    assert result["extraction_mode"] == "snapshot"
    assert result["record_count"] == 2
    assert result["file_count"] == 1
    assert result["watermark_committed"] is False

    pipeline.storage.upload_bytes.assert_called_once()
    pipeline.manifest_manager.save_manifest.assert_called_once()


def test_metadata_enrichment(pipeline):
    """Uploaded Parquet files should contain ingestion metadata."""

    pipeline.ingest_dataset("support_refunds_disputes")

    kwargs = pipeline.storage.upload_bytes.call_args.kwargs

    table = deserialize_parquet(kwargs["content"])

    assert table.num_rows == 2
    assert "_source_system" in table.column_names
    assert "_source_dataset" in table.column_names
    assert "_ingested_at" in table.column_names
    assert "_batch_id" in table.column_names

    assert table["_source_system"][0].as_py() == "google_sheets"
    assert (
        table["_source_dataset"][0].as_py()
        == "support_refunds_disputes"
    )
    assert table["_batch_id"][0].as_py() == (
        "validation-batch-001"
    )


def test_manifest_record_reconciliation(pipeline):
    """Manifest counts should match persisted records and files."""

    pipeline.ingest_dataset("support_refunds_disputes")

    manifest = (
        pipeline.manifest_manager.save_manifest.call_args.args[0]
    )

    assert manifest["record_count"] == 2
    assert manifest["file_count"] == 1
    assert manifest["status"] == "SUCCESS"
    assert manifest["extraction_mode"] == "snapshot"

    assert sum(
        item["record_count"]
        for item in manifest["files"]
    ) == manifest["record_count"]


def test_multiple_batch_ingestion(pipeline, sample_table):
    """Multiple extraction batches should create multiple files."""

    pipeline.extractor.extract_batches.side_effect = (
        lambda dataset_name: iter(
            [sample_table, sample_table]
        )
    )

    result = pipeline.ingest_dataset(
        "support_refunds_disputes"
    )

    assert result["record_count"] == 4
    assert result["file_count"] == 2

    calls = pipeline.storage.upload_bytes.call_args_list

    assert calls[0].kwargs["key"].endswith(
        "part-00001.parquet"
    )
    assert calls[1].kwargs["key"].endswith(
        "part-00002.parquet"
    )


def test_empty_dataset_creates_manifest_without_files(pipeline):
    """Empty datasets should create a zero-record manifest."""

    pipeline.extractor.extract_batches.side_effect = (
        lambda dataset_name: iter([])
    )

    result = pipeline.ingest_dataset(
        "support_refunds_disputes"
    )

    assert result["status"] == "SUCCESS"
    assert result["record_count"] == 0
    assert result["file_count"] == 0

    pipeline.storage.upload_bytes.assert_not_called()
    pipeline.manifest_manager.save_manifest.assert_called_once()

    manifest = (
        pipeline.manifest_manager.save_manifest.call_args.args[0]
    )

    assert manifest["record_count"] == 0
    assert manifest["files"] == []


def test_source_transfer_disabled(config, sample_table):
    """Disabled source transfer must block extraction."""

    config["ingestion"]["allow_source_data_transfer"] = False

    with (
        patch(
            "cdebite.ingestion.google_sheets_pipeline.GoogleSheetsExtractor"
        ),
        patch(
            "cdebite.ingestion.google_sheets_pipeline.S3Storage"
        ),
    ):
        instance = GoogleSheetsIngestionPipeline(config)

    with pytest.raises(
        PermissionError,
        match="Source data transfer is disabled",
    ):
        instance.ingest_dataset("support_refunds_disputes")

    instance.extractor.extract_batches.assert_not_called()
    instance.storage.upload_bytes.assert_not_called()


def test_unconfigured_dataset_is_rejected(pipeline):
    """Unconfigured datasets must not be extracted."""

    with pytest.raises(
        ExtractionError,
        match="Unconfigured Google Sheets dataset",
    ):
        pipeline.ingest_dataset("unknown_dataset")

    pipeline.extractor.extract_batches.assert_not_called()


def test_non_snapshot_mode_is_rejected(pipeline):
    """Google Sheets datasets must use snapshot extraction."""

    pipeline.source_config["datasets"][
        "support_refunds_disputes"
    ]["extraction_mode"] = "incremental"

    with pytest.raises(
        ExtractionError,
        match="must use snapshot extraction",
    ):
        pipeline.ingest_dataset("support_refunds_disputes")

    pipeline.extractor.extract_batches.assert_not_called()


def test_storage_failure_prevents_manifest_creation(pipeline):
    """Manifest must not be committed after an S3 upload failure."""

    pipeline.storage.upload_bytes.side_effect = StorageError(
        "Synthetic S3 failure"
    )

    with pytest.raises(
        StorageError,
        match="Synthetic S3 failure",
    ):
        pipeline.ingest_dataset("support_refunds_disputes")

    pipeline.manifest_manager.save_manifest.assert_not_called()


def test_ingest_all_processes_configured_datasets(pipeline):
    """All configured datasets should be ingested sequentially."""

    results = pipeline.ingest_all()

    assert len(results) == 2

    assert [
        result["source_dataset"]
        for result in results
    ] == [
        "support_refunds_disputes",
        "restaurant_commission_contracts",
    ]

    assert all(
        result["status"] == "SUCCESS"
        for result in results
    )


def test_ingest_all_requires_authorization(config):
    """Bulk ingestion must check authorization before extraction."""

    config["ingestion"]["allow_source_data_transfer"] = False

    with (
        patch(
            "cdebite.ingestion.google_sheets_pipeline.GoogleSheetsExtractor"
        ),
        patch(
            "cdebite.ingestion.google_sheets_pipeline.S3Storage"
        ),
    ):
        instance = GoogleSheetsIngestionPipeline(config)

    with pytest.raises(
        PermissionError,
        match="Source data transfer is disabled",
    ):
        instance.ingest_all()

    instance.extractor.extract_batches.assert_not_called()
    instance.storage.upload_bytes.assert_not_called()
