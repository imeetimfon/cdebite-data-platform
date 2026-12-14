"""Unit tests for PostgreSQL batch extraction."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock
from uuid import UUID

import psycopg
import pyarrow as pa
import pytest

from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.ingestion.postgres_batch import (
    PostgresBatchExtractor,
    rows_to_arrow,
)


@pytest.fixture
def sample_schema():
    """Provide an explicitly typed Arrow schema."""
    return pa.schema(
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


@pytest.fixture
def sample_rows():
    """Provide synthetic PostgreSQL records."""
    return [
        (
            UUID("00000000-0000-0000-0000-000000000001"),
            Decimal("12500.75"),
            Decimal("4.815554"),
            datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        ),
        (
            UUID("00000000-0000-0000-0000-000000000002"),
            Decimal("8750.50"),
            None,
            datetime(2026, 12, 12, 18, 1, tzinfo=UTC),
        ),
    ]


@pytest.fixture
def extractor():
    """Provide a mocked PostgreSQL extractor."""
    mock = MagicMock()

    mock.schema = "cde_capstone_project"
    mock.batch_size = 5000

    mock.config = {
        "ingestion": {
            "allow_source_data_transfer": True,
        }
    }

    mock.source_config = {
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

    return mock


@pytest.fixture
def batch_extractor(extractor):
    """Initialize the batch extraction utility."""
    return PostgresBatchExtractor(extractor)


@pytest.fixture
def upper_bound():
    """Provide a deterministic extraction upper bound."""
    return datetime(
        2026, 12, 12, 19, 0, tzinfo=UTC
    )


def test_rows_to_arrow(sample_rows, sample_schema):
    """Records should convert into the expected Arrow table."""
    table = rows_to_arrow(sample_rows, sample_schema)

    assert table.num_rows == 2
    assert table.num_columns == 4
    assert table.schema == sample_schema


def test_uuid_conversion(sample_rows, sample_schema):
    """UUID objects should be converted to strings."""
    table = rows_to_arrow(sample_rows, sample_schema)

    assert table["order_id"][0].as_py() == str(
        sample_rows[0][0]
    )


def test_decimal_preservation(sample_rows, sample_schema):
    """Decimal precision must be preserved."""
    table = rows_to_arrow(sample_rows, sample_schema)

    assert table["total_amount"][0].as_py() == (
        Decimal("12500.75")
    )

    assert table["delivery_latitude"][0].as_py() == (
        Decimal("4.815554")
    )


def test_nullable_field_preservation(
    sample_rows, sample_schema
):
    """Nullable values should remain null."""
    table = rows_to_arrow(sample_rows, sample_schema)

    assert table["delivery_latitude"].null_count == 1
    assert table["delivery_latitude"][1].as_py() is None


def test_timestamp_preservation(sample_rows, sample_schema):
    """UTC timestamp values should remain unchanged."""
    table = rows_to_arrow(sample_rows, sample_schema)

    assert table["updated_at"][0].as_py() == (
        sample_rows[0][3]
    )


def test_empty_rows(sample_schema):
    """Empty results should preserve the declared schema."""
    table = rows_to_arrow([], sample_schema)

    assert table.num_rows == 0
    assert table.schema == sample_schema


def test_invalid_row_length(sample_schema):
    """Rows with incorrect lengths should be rejected."""
    with pytest.raises(SchemaValidationError):
        rows_to_arrow(
            [("invalid-row",)],
            sample_schema,
        )


def test_nonnullable_field_rejected(
    sample_rows, sample_schema
):
    """Unexpected nulls in required fields should be rejected."""
    row = list(sample_rows[0])
    row[0] = None

    with pytest.raises(SchemaValidationError):
        rows_to_arrow([row], sample_schema)


def test_invalid_decimal_value(sample_rows, sample_schema):
    """Incompatible decimal values should be rejected."""
    row = list(sample_rows[0])
    row[1] = "invalid-decimal"

    with pytest.raises(SchemaValidationError):
        rows_to_arrow([row], sample_schema)


def test_invalid_batch_size(extractor):
    """Non-positive batch sizes should be rejected."""
    extractor.batch_size = 0

    with pytest.raises(ExtractionError):
        PostgresBatchExtractor(extractor)


def test_snapshot_query(batch_extractor):
    """Snapshot queries should not include watermark filters."""
    schema = pa.schema(
        [
            pa.field("courier_id", pa.string()),
            pa.field("city", pa.string()),
        ]
    )

    query, parameters = batch_extractor.build_query(
        "couriers",
        schema,
    )

    query_text = query.as_string()

    assert 'FROM "cde_capstone_project"."couriers"' in query_text
    assert 'ORDER BY "courier_id"' in query_text
    assert "WHERE" not in query_text
    assert parameters == ()


def test_initial_incremental_query(
    batch_extractor, sample_schema, upper_bound
):
    """Initial incremental loads should use an upper bound."""
    query, parameters = batch_extractor.build_query(
        "orders",
        sample_schema,
        upper_bound=upper_bound,
    )

    query_text = query.as_string()

    assert 'WHERE "updated_at" <= %s' in query_text
    assert parameters == (upper_bound,)


def test_incremental_query(
    batch_extractor, sample_schema, upper_bound
):
    """Incremental queries should use both extraction bounds."""
    lower_bound = upper_bound - timedelta(hours=1)

    query, parameters = batch_extractor.build_query(
        "orders",
        sample_schema,
        lower_bound=lower_bound,
        upper_bound=upper_bound,
    )

    query_text = query.as_string()

    assert (
        'WHERE "updated_at" > %s AND "updated_at" <= %s'
        in query_text
    )

    assert (
        'ORDER BY "updated_at", "order_id"'
        in query_text
    )

    assert parameters == (lower_bound, upper_bound)


def test_missing_upper_bound(
    batch_extractor, sample_schema
):
    """Incremental extraction requires an upper bound."""
    with pytest.raises(ExtractionError):
        batch_extractor.build_query(
            "orders",
            sample_schema,
        )


def test_invalid_extraction_bounds(
    batch_extractor, sample_schema, upper_bound
):
    """The lower bound must not exceed the upper bound."""
    lower_bound = upper_bound + timedelta(hours=1)

    with pytest.raises(ExtractionError):
        batch_extractor.build_query(
            "orders",
            sample_schema,
            lower_bound=lower_bound,
            upper_bound=upper_bound,
        )


def test_unconfigured_table(
    batch_extractor, sample_schema
):
    """Unconfigured source tables should be rejected."""
    with pytest.raises(ExtractionError):
        batch_extractor.build_query(
            "unknown_table",
            sample_schema,
        )


def test_missing_primary_key(batch_extractor, upper_bound):
    """Extraction requires a configured primary key column."""
    schema = pa.schema(
        [
            pa.field(
                "updated_at",
                pa.timestamp("us", tz="UTC"),
            )
        ]
    )

    with pytest.raises(SchemaValidationError):
        batch_extractor.build_query(
            "orders",
            schema,
            upper_bound=upper_bound,
        )


def test_missing_watermark_column(
    batch_extractor, upper_bound
):
    """Incremental schemas require the watermark column."""
    schema = pa.schema(
        [
            pa.field("order_id", pa.string()),
        ]
    )

    with pytest.raises(SchemaValidationError):
        batch_extractor.build_query(
            "orders",
            schema,
            upper_bound=upper_bound,
        )


def test_snapshot_watermark_rejected(
    batch_extractor, upper_bound
):
    """Snapshot extraction must not accept watermark bounds."""
    schema = pa.schema(
        [
            pa.field("courier_id", pa.string()),
        ]
    )

    with pytest.raises(ExtractionError):
        batch_extractor.build_query(
            "couriers",
            schema,
            upper_bound=upper_bound,
        )


def test_extract_batches(
    batch_extractor,
    sample_rows,
    sample_schema,
    upper_bound,
):
    """Records should be yielded in controlled batches."""
    batch_extractor.schema_manager.get_arrow_schema = (
        MagicMock(return_value=sample_schema)
    )

    connection = (
        batch_extractor.extractor.connect
        .return_value.__enter__.return_value
    )

    cursor = (
        connection.cursor
        .return_value.__enter__.return_value
    )

    cursor.fetchmany.side_effect = [
        [sample_rows[0]],
        [sample_rows[1]],
        [],
    ]

    batches = list(
        batch_extractor.extract_batches(
            "orders",
            upper_bound=upper_bound,
        )
    )

    assert len(batches) == 2
    assert sum(batch.num_rows for batch in batches) == 2

    assert cursor.fetchmany.call_count == 3

    cursor.fetchmany.assert_called_with(5000)

    connection.cursor.assert_called_once_with(
        name="cdebite_extraction"
    )


def test_empty_extraction(
    batch_extractor, sample_schema, upper_bound
):
    """Empty extraction results should yield no batches."""
    batch_extractor.schema_manager.get_arrow_schema = (
        MagicMock(return_value=sample_schema)
    )

    connection = (
        batch_extractor.extractor.connect
        .return_value.__enter__.return_value
    )

    cursor = (
        connection.cursor
        .return_value.__enter__.return_value
    )

    cursor.fetchmany.return_value = []

    batches = list(
        batch_extractor.extract_batches(
            "orders",
            upper_bound=upper_bound,
        )
    )

    assert batches == []


def test_extraction_failure(
    batch_extractor, sample_schema, upper_bound
):
    """Database failures should raise ExtractionError."""
    batch_extractor.schema_manager.get_arrow_schema = (
        MagicMock(return_value=sample_schema)
    )

    batch_extractor.extractor.connect.side_effect = (
        psycopg.OperationalError(
            "Synthetic database failure"
        )
    )

    with pytest.raises(ExtractionError):
        list(
            batch_extractor.extract_batches(
                "orders",
                upper_bound=upper_bound,
            )
        )


def test_unauthorized_source_transfer(
    batch_extractor, upper_bound
):
    """Unauthorized source extraction must be prevented."""
    batch_extractor.extractor.config["ingestion"][
        "allow_source_data_transfer"
    ] = False

    batch_extractor.schema_manager.get_arrow_schema = (
        MagicMock()
    )

    with pytest.raises(PermissionError):
        list(
            batch_extractor.extract_batches(
                "orders",
                upper_bound=upper_bound,
            )
        )

    batch_extractor.extractor.connect.assert_not_called()

    batch_extractor.schema_manager.get_arrow_schema.assert_not_called()