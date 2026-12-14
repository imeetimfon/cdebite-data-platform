"""PostgreSQL schema discovery and Arrow data type mapping."""

from typing import Any

import psycopg
import pyarrow as pa

from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.common.logger import get_logger
from cdebite.ingestion.postgres import PostgresExtractor

logger = get_logger(__name__)


def map_postgres_type(
    data_type: str,
    precision: int | None = None,
    scale: int | None = None,
) -> pa.DataType:
    """Map a PostgreSQL data type to an Arrow data type."""

    type_mapping = {
        "uuid": pa.string(),
        "character varying": pa.string(),
        "character": pa.string(),
        "text": pa.string(),
        "smallint": pa.int16(),
        "integer": pa.int32(),
        "bigint": pa.int64(),
        "boolean": pa.bool_(),
        "real": pa.float32(),
        "double precision": pa.float64(),
        "timestamp with time zone": pa.timestamp(
            "us", tz="UTC"
        ),
        "timestamp without time zone": pa.timestamp("us"),
        "date": pa.date32(),
    }

    if data_type in type_mapping:
        return type_mapping[data_type]

    if data_type in {"numeric", "decimal"}:
        if precision is None or scale is None:
            raise SchemaValidationError(
                "Numeric precision and scale must be defined"
            )

        if 1 <= precision <= 38:
            return pa.decimal128(precision, scale)

        if 39 <= precision <= 76:
            return pa.decimal256(precision, scale)

        raise SchemaValidationError(
            f"Unsupported numeric precision: {precision}"
        )

    raise SchemaValidationError(
        f"Unsupported PostgreSQL data type: {data_type}"
    )


class PostgresSchemaManager:
    """Discover and map PostgreSQL table schemas."""

    def __init__(
        self,
        extractor: PostgresExtractor,
    ) -> None:
        """Initialize the PostgreSQL schema manager."""

        self.extractor = extractor

    def discover_columns(
        self,
        table_name: str,
    ) -> list[dict[str, Any]]:
        """Retrieve column metadata from PostgreSQL."""

        query = """
            SELECT
                column_name,
                data_type,
                is_nullable,
                numeric_precision,
                numeric_scale,
                ordinal_position
            FROM information_schema.columns
            WHERE table_schema = %s
              AND table_name = %s
            ORDER BY ordinal_position
        """

        try:
            with (
                self.extractor.connect() as connection,
                connection.cursor() as cursor,
            ):
                cursor.execute(
                    query,
                    (
                        self.extractor.schema,
                        table_name,
                    ),
                )

                rows = cursor.fetchall()

        except psycopg.Error:
            raise ExtractionError(
                f"Schema discovery failed: {table_name}"
            ) from None

        if not rows:
            raise SchemaValidationError(
                f"No columns discovered for table: {table_name}"
            )

        columns = [
            {
                "column_name": row[0],
                "data_type": row[1],
                "nullable": row[2] == "YES",
                "numeric_precision": row[3],
                "numeric_scale": row[4],
                "ordinal_position": row[5],
            }
            for row in rows
        ]

        logger.info(
            "Schema discovered: table=%s columns=%d",
            table_name,
            len(columns),
        )

        return columns

    def build_arrow_schema(
        self,
        columns: list[dict[str, Any]],
    ) -> pa.Schema:
        """Build an Arrow schema from PostgreSQL metadata."""

        if not columns:
            raise SchemaValidationError(
                "Cannot build schema without columns"
            )

        fields = []

        for column in columns:
            arrow_type = map_postgres_type(
                data_type=column["data_type"],
                precision=column["numeric_precision"],
                scale=column["numeric_scale"],
            )

            field = pa.field(
                name=column["column_name"],
                type=arrow_type,
                nullable=column["nullable"],
            )

            fields.append(field)

        return pa.schema(fields)

    def get_arrow_schema(
        self,
        table_name: str,
    ) -> pa.Schema:
        """Discover and construct a table's Arrow schema."""

        columns = self.discover_columns(table_name)
        schema = self.build_arrow_schema(columns)

        logger.info(
            "Arrow schema generated: table=%s fields=%d",
            table_name,
            len(schema),
        )

        return schema