"""PostgreSQL batch extraction and Arrow record conversion."""

from collections.abc import Iterator, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg
import pyarrow as pa
from psycopg import sql

from cdebite.common.config import (
    require_source_transfer_authorization,
)
from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.common.logger import get_logger
from cdebite.common.watermark import normalize_timestamp
from cdebite.ingestion.postgres import PostgresExtractor
from cdebite.ingestion.postgres_schema import (
    PostgresSchemaManager,
)

logger = get_logger(__name__)


def rows_to_arrow(
    rows: Sequence[Sequence[Any]],
    schema: pa.Schema,
) -> pa.Table:
    """Convert PostgreSQL rows to an explicitly typed Arrow table."""

    values = [[] for _ in schema]

    for row in rows:
        if len(row) != len(schema):
            raise SchemaValidationError(
                "Row length does not match Arrow schema"
            )

        for index, field in enumerate(schema):
            value = row[index]

            if value is None and not field.nullable:
                raise SchemaValidationError(
                    f"Unexpected null in column: {field.name}"
                )

            if isinstance(value, UUID):
                value = str(value)

            values[index].append(value)

    try:
        arrays = [
            pa.array(
                column_values,
                type=field.type,
            )
            for column_values, field in zip(
                values,
                schema,
                strict=True,
            )
        ]

        table = pa.Table.from_arrays(
            arrays,
            schema=schema,
        )

        table.validate(full=True)

    except (
        pa.ArrowException,
        TypeError,
        ValueError,
        OverflowError,
    ) as exc:
        raise SchemaValidationError(
            "PostgreSQL record conversion failed"
        ) from exc

    return table


class PostgresBatchExtractor:
    """Extract PostgreSQL tables in controlled batches."""

    def __init__(
        self,
        extractor: PostgresExtractor,
    ) -> None:
        """Initialize batch extraction dependencies."""

        self.extractor = extractor
        self.schema_manager = PostgresSchemaManager(
            extractor
        )
        self.batch_size = extractor.batch_size
        self.tables = extractor.source_config["tables"]

        if self.batch_size <= 0:
            raise ExtractionError(
                "Batch size must be greater than zero"
            )

    def build_query(
        self,
        table_name: str,
        schema: pa.Schema,
        lower_bound: datetime | None = None,
        upper_bound: datetime | None = None,
    ) -> tuple[sql.Composable, tuple[Any, ...]]:
        """Construct a parameterized extraction query."""

        if table_name not in self.tables:
            raise ExtractionError(
                f"Unconfigured source table: {table_name}"
            )

        table_config = self.tables[table_name]
        primary_key = table_config["primary_key"]
        extraction_mode = table_config["extraction_mode"]

        if primary_key not in schema.names:
            raise SchemaValidationError(
                f"Primary key not found: {primary_key}"
            )

        query = sql.SQL(
            "SELECT {} FROM {}.{}"
        ).format(
            sql.SQL(", ").join(
                sql.Identifier(name)
                for name in schema.names
            ),
            sql.Identifier(self.extractor.schema),
            sql.Identifier(table_name),
        )

        if extraction_mode == "snapshot":
            if (
                lower_bound is not None
                or upper_bound is not None
            ):
                raise ExtractionError(
                    "Snapshot extraction does not use watermarks"
                )

            query += sql.SQL(
                " ORDER BY {}"
            ).format(
                sql.Identifier(primary_key)
            )

            return query, ()

        if extraction_mode != "incremental":
            raise ExtractionError(
                f"Invalid extraction mode: {extraction_mode}"
            )

        watermark_column = table_config[
            "watermark_column"
        ]

        if watermark_column not in schema.names:
            raise SchemaValidationError(
                f"Watermark column not found: {watermark_column}"
            )

        if upper_bound is None:
            raise ExtractionError(
                "Incremental extraction requires an upper bound"
            )

        upper_bound = normalize_timestamp(upper_bound)

        if lower_bound is not None:
            lower_bound = normalize_timestamp(lower_bound)

            if lower_bound > upper_bound:
                raise ExtractionError(
                    "Lower bound cannot exceed upper bound"
                )

            query += sql.SQL(
                " WHERE {} > %s AND {} <= %s"
            ).format(
                sql.Identifier(watermark_column),
                sql.Identifier(watermark_column),
            )

            parameters = (lower_bound, upper_bound)

        else:
            query += sql.SQL(
                " WHERE {} <= %s"
            ).format(
                sql.Identifier(watermark_column)
            )

            parameters = (upper_bound,)

        query += sql.SQL(
            " ORDER BY {}, {}"
        ).format(
            sql.Identifier(watermark_column),
            sql.Identifier(primary_key),
        )

        return query, parameters

    def extract_batches(
        self,
        table_name: str,
        lower_bound: datetime | None = None,
        upper_bound: datetime | None = None,
    ) -> Iterator[pa.Table]:
        """Yield Arrow tables from a PostgreSQL source table."""

        require_source_transfer_authorization(
            self.extractor.config
        )

        schema = self.schema_manager.get_arrow_schema(
            table_name
        )

        query, parameters = self.build_query(
            table_name=table_name,
            schema=schema,
            lower_bound=lower_bound,
            upper_bound=upper_bound,
        )

        total_records = 0
        batch_number = 0

        try:
            with (
                self.extractor.connect() as connection,
                connection.transaction(),
                connection.cursor(
                    name="cdebite_extraction"
                ) as cursor,
            ):
                cursor.execute(query, parameters)

                while rows := cursor.fetchmany(
                    self.batch_size
                ):
                    batch_number += 1

                    table = rows_to_arrow(
                        rows,
                        schema,
                    )

                    total_records += table.num_rows

                    logger.info(
                        "Batch extracted: "
                        "table=%s batch=%d records=%d",
                        table_name,
                        batch_number,
                        table.num_rows,
                    )

                    yield table

        except psycopg.Error as exc:
            logger.exception(
                "PostgreSQL extraction failed: table=%s",
                table_name,
            )
            raise ExtractionError(
                f"PostgreSQL extraction failed: {table_name}: {exc}"
            ) from exc

        logger.info(
            "Extraction completed: "
            "table=%s batches=%d records=%d",
            table_name,
            batch_number,
            total_records,
        )