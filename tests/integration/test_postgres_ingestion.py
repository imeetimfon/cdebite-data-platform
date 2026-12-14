"""Live S3 integration test using synthetic PostgreSQL records."""

import os
from copy import deepcopy
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pytest

from cdebite.common.config import load_config
from cdebite.common.parquet import deserialize_parquet
from cdebite.ingestion.postgres_pipeline import (
    PostgresIngestionPipeline,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_AWS_INTEGRATION_TESTS") != "true",
    reason="Live AWS integration testing is disabled",
)

EXPECTED_ACCOUNT = "454199085321"
EXPECTED_BUCKET = "cdebite-datalake-454199085321"


def build_synthetic_table() -> pa.Table:
    """Create synthetic records using the validated Arrow types."""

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
                "delivery_latitude",
                pa.decimal128(9, 6),
            ),
            pa.field(
                "updated_at",
                pa.timestamp("us", tz="UTC"),
                nullable=False,
            ),
        ]
    )

    records = [
        {
            "order_id": "synthetic-order-001",
            "total_amount": Decimal("12500.75"),
            "delivery_latitude": Decimal("4.815554"),
            "updated_at": datetime(
                2026, 12, 12, 18, 0, tzinfo=UTC
            ),
        },
        {
            "order_id": "synthetic-order-002",
            "total_amount": Decimal("8750.50"),
            "delivery_latitude": None,
            "updated_at": datetime(
                2026, 12, 12, 18, 1, tzinfo=UTC
            ),
        },
        {
            "order_id": "synthetic-order-003",
            "total_amount": Decimal("3200.25"),
            "delivery_latitude": Decimal("6.524379"),
            "updated_at": datetime(
                2026, 12, 12, 18, 2, tzinfo=UTC
            ),
        },
    ]

    return pa.Table.from_pylist(
        records,
        schema=schema,
    )


def test_postgres_synthetic_ingestion():
    """Validate ingestion against the actual destination S3 bucket."""

    original_config = load_config()

    assert (
        original_config["ingestion"][
            "allow_source_data_transfer"
        ]
        is False
    )

    assert (
        original_config["aws"]["destination_profile"]
        == "cdebite-dev"
    )

    assert (
        original_config["destination"]["bucket"]
        == EXPECTED_BUCKET
    )

    config = deepcopy(original_config)

    run_id = uuid4().hex[:12]

    validation_prefix = (
        f"validation/postgres_integration/{run_id}"
    )

    config["destination"]["raw_prefix"] = (
        f"{validation_prefix}/raw"
    )

    config["destination"]["manifest_prefix"] = (
        f"{validation_prefix}/metadata/manifests"
    )

    config["destination"]["watermark_prefix"] = (
        f"{validation_prefix}/metadata/watermarks"
    )

    config["sources"]["postgres"]["tables"] = {
        "synthetic_orders": {
            "primary_key": "order_id",
            "extraction_mode": "incremental",
            "watermark_column": "updated_at",
        }
    }

    synthetic_table = build_synthetic_table()

    # Mock all PostgreSQL source access.
    with (
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresExtractor"
        ) as mock_extractor,
        patch(
            "cdebite.ingestion.postgres_pipeline.PostgresBatchExtractor"
        ) as mock_batch,
    ):
        mock_batch.return_value.extract_batches.side_effect = (
            lambda **kwargs: (
                table for table in [synthetic_table]
            )
        )

        # Authorization applies only to this synthetic configuration.
        config["ingestion"][
            "allow_source_data_transfer"
        ] = True

        pipeline = PostgresIngestionPipeline(config)

        pipeline.storage.client.head_bucket(
            Bucket=EXPECTED_BUCKET,
            ExpectedBucketOwner=EXPECTED_ACCOUNT,
        )

        initial_watermark = (
            pipeline.watermark_manager.get_watermark(
                "postgres",
                "synthetic_orders",
            )
        )

        assert initial_watermark is None

        result = pipeline.ingest_table(
            "synthetic_orders"
        )

        mock_extractor.return_value.connect.assert_not_called()

        mock_batch.return_value.extract_batches.assert_called_once()

    assert result["status"] == "SUCCESS"
    assert result["record_count"] == 3
    assert result["file_count"] == 1
    assert result["watermark_committed"] is True

    manifest = pipeline.manifest_manager.load_manifest(
        "postgres",
        "synthetic_orders",
        result["batch_id"],
    )

    assert manifest["record_count"] == 3
    assert manifest["file_count"] == 1
    assert manifest["status"] == "SUCCESS"

    file_metadata = manifest["files"][0]
    object_key = file_metadata["key"]

    assert object_key.startswith(
        f"{validation_prefix}/raw/"
    )

    assert file_metadata["record_count"] == 3

    content = pipeline.storage.download_bytes(
        object_key
    )

    restored_table = deserialize_parquet(content)

    assert restored_table.num_rows == 3
    assert restored_table.num_columns == 8

    assert len(content) == file_metadata["size_bytes"]

    assert restored_table.select(
        synthetic_table.column_names
    ).equals(synthetic_table)

    assert restored_table["_batch_id"].to_pylist() == (
        [result["batch_id"]] * 3
    )

    assert restored_table["_source_system"].to_pylist() == (
        ["postgres"] * 3
    )

    assert restored_table["_source_dataset"].to_pylist() == (
        ["synthetic_orders"] * 3
    )

    total_amount = sum(
        restored_table["total_amount"].to_pylist()
    )

    assert total_amount == Decimal("24451.50")

    object_metadata = pipeline.storage.client.head_object(
        Bucket=EXPECTED_BUCKET,
        Key=object_key,
        ExpectedBucketOwner=EXPECTED_ACCOUNT,
    )

    assert object_metadata["ServerSideEncryption"] == "AES256"

    watermark = pipeline.watermark_manager.get_watermark(
        "postgres",
        "synthetic_orders",
    )

    assert watermark is not None

    assert watermark.isoformat() == (
        manifest["extraction_bounds"]["upper_bound"]
    )

    assert (
        original_config["ingestion"][
            "allow_source_data_transfer"
        ]
        is False
    )

    print()
    print("=" * 60)
    print("POSTGRESQL SYNTHETIC INTEGRATION RESULTS")
    print("=" * 60)
    print("Validation prefix:", validation_prefix)
    print("Batch ID:", result["batch_id"])
    print("Records persisted:", restored_table.num_rows)
    print("Columns persisted:", restored_table.num_columns)
    print("Parquet files:", result["file_count"])
    print("Parquet size:", len(content), "bytes")
    print("Total amount:", total_amount)
    print("Manifest key:", result["manifest_key"])
    print("Manifest status:", manifest["status"])
    print("Watermark:", watermark.isoformat())
    print("Encryption:", object_metadata["ServerSideEncryption"])
    print("Actual source records transferred: 0")
    print("PASS: Synthetic PostgreSQL ingestion validated")