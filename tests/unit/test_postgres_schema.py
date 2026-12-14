"""Unit tests for PostgreSQL schema discovery and mapping."""

from unittest.mock import MagicMock

import psycopg
import pyarrow as pa
import pytest

from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.ingestion.postgres_schema import (
    PostgresSchemaManager,
    map_postgres_type,
)


@pytest.fixture
def manager():
    """Initialize schema manager with a mocked extractor."""
    extractor = MagicMock()
    extractor.schema = "cde_capstone_project"

    return PostgresSchemaManager(extractor)


@pytest.fixture
def sample_columns():
    """Provide synthetic PostgreSQL column metadata."""
    return [
        {
            "column_name": "order_id",
            "data_type": "uuid",
            "nullable": False,
            "numeric_precision": None,
            "numeric_scale": None,
            "ordinal_position": 1,
        },
        {
            "column_name": "total_amount",
            "data_type": "numeric",
            "nullable": False,
            "numeric_precision": 10,
            "numeric_scale": 2,
            "ordinal_position": 2,
        },
        {
            "column_name": "delivery_latitude",
            "data_type": "numeric",
            "nullable": True,
            "numeric_precision": 9,
            "numeric_scale": 6,
            "ordinal_position": 3,
        },
        {
            "column_name": "updated_at",
            "data_type": "timestamp with time zone",
            "nullable": False,
            "numeric_precision": None,
            "numeric_scale": None,
            "ordinal_position": 4,
        },
    ]


@pytest.mark.parametrize(
    ("postgres_type", "expected"),
    [
        ("uuid", pa.string()),
        ("character varying", pa.string()),
        ("character", pa.string()),
        ("text", pa.string()),
        ("smallint", pa.int16()),
        ("integer", pa.int32()),
        ("bigint", pa.int64()),
        ("boolean", pa.bool_()),
        ("real", pa.float32()),
        ("double precision", pa.float64()),
        (
            "timestamp with time zone",
            pa.timestamp("us", tz="UTC"),
        ),
        (
            "timestamp without time zone",
            pa.timestamp("us"),
        ),
        ("date", pa.date32()),
    ],
)
def test_standard_type_mapping(postgres_type, expected):
    """Standard PostgreSQL types should map correctly."""
    assert map_postgres_type(postgres_type) == expected


def test_monetary_decimal_mapping():
    """Monetary values should preserve precision and scale."""
    result = map_postgres_type(
        "numeric",
        precision=10,
        scale=2,
    )

    assert result == pa.decimal128(10, 2)


def test_geographic_decimal_mapping():
    """Geographic coordinates should preserve precision."""
    result = map_postgres_type(
        "numeric",
        precision=9,
        scale=6,
    )

    assert result == pa.decimal128(9, 6)


def test_high_precision_decimal_mapping():
    """High-precision numeric values should use decimal256."""
    result = map_postgres_type(
        "numeric",
        precision=50,
        scale=10,
    )

    assert result == pa.decimal256(50, 10)


def test_missing_numeric_precision():
    """Undefined numeric precision should be rejected."""
    with pytest.raises(SchemaValidationError):
        map_postgres_type(
            "numeric",
            precision=None,
            scale=2,
        )


def test_missing_numeric_scale():
    """Undefined numeric scale should be rejected."""
    with pytest.raises(SchemaValidationError):
        map_postgres_type(
            "numeric",
            precision=10,
            scale=None,
        )


def test_unsupported_numeric_precision():
    """Precision beyond Arrow limits should be rejected."""
    with pytest.raises(SchemaValidationError):
        map_postgres_type(
            "numeric",
            precision=77,
            scale=2,
        )


def test_unsupported_postgres_type():
    """Unrecognized PostgreSQL types should be rejected."""
    with pytest.raises(SchemaValidationError):
        map_postgres_type("unsupported_type")


def test_discover_columns(manager):
    """Column metadata should be retrieved and structured."""

    connection = (
        manager.extractor.connect
        .return_value.__enter__.return_value
    )

    cursor = (
        connection.cursor
        .return_value.__enter__.return_value
    )

    cursor.fetchall.return_value = [
        ("order_id", "uuid", "NO", None, None, 1),
        ("total_amount", "numeric", "NO", 10, 2, 2),
        ("delivery_latitude", "numeric", "YES", 9, 6, 3),
    ]

    columns = manager.discover_columns("orders")

    assert len(columns) == 3
    assert columns[0]["column_name"] == "order_id"
    assert columns[0]["nullable"] is False
    assert columns[1]["numeric_precision"] == 10
    assert columns[1]["numeric_scale"] == 2
    assert columns[2]["nullable"] is True

    cursor.execute.assert_called_once()

    parameters = cursor.execute.call_args.args[1]

    assert parameters == (
        "cde_capstone_project",
        "orders",
    )


def test_discover_missing_table(manager):
    """A table with no discovered columns should be rejected."""

    connection = (
        manager.extractor.connect
        .return_value.__enter__.return_value
    )

    cursor = (
        connection.cursor
        .return_value.__enter__.return_value
    )

    cursor.fetchall.return_value = []

    with pytest.raises(SchemaValidationError):
        manager.discover_columns("missing_table")


def test_schema_discovery_failure(manager):
    """Database failures should raise ExtractionError."""

    manager.extractor.connect.side_effect = (
        psycopg.OperationalError(
            "Synthetic database failure"
        )
    )

    with pytest.raises(ExtractionError):
        manager.discover_columns("orders")


def test_build_arrow_schema(manager, sample_columns):
    """Arrow schema should preserve column types and order."""

    schema = manager.build_arrow_schema(sample_columns)

    assert len(schema) == 4

    assert schema.names == [
        "order_id",
        "total_amount",
        "delivery_latitude",
        "updated_at",
    ]

    assert schema.field("order_id").type == pa.string()

    assert schema.field("total_amount").type == (
        pa.decimal128(10, 2)
    )

    assert schema.field("delivery_latitude").type == (
        pa.decimal128(9, 6)
    )

    assert schema.field("updated_at").type == (
        pa.timestamp("us", tz="UTC")
    )


def test_schema_nullability(manager, sample_columns):
    """Arrow schema should preserve source nullability."""

    schema = manager.build_arrow_schema(sample_columns)

    assert schema.field("order_id").nullable is False
    assert schema.field("total_amount").nullable is False
    assert schema.field("delivery_latitude").nullable is True
    assert schema.field("updated_at").nullable is False


def test_empty_schema_rejected(manager):
    """An empty column definition should be rejected."""

    with pytest.raises(SchemaValidationError):
        manager.build_arrow_schema([])


def test_get_arrow_schema(manager, sample_columns):
    """Schema discovery and mapping should work together."""

    manager.discover_columns = MagicMock(
        return_value=sample_columns
    )

    schema = manager.get_arrow_schema("orders")

    assert isinstance(schema, pa.Schema)
    assert len(schema) == 4

    manager.discover_columns.assert_called_once_with(
        "orders"
    )