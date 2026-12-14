"""Parquet serialization and ingestion metadata utilities."""

from datetime import UTC, datetime
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq

from cdebite.common.exceptions import (
    SchemaValidationError,
    SerializationError,
)
from cdebite.common.logger import get_logger

logger = get_logger(__name__)


METADATA_COLUMNS = (
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id",
)


def enrich_metadata(
    table: pa.Table,
    source_system: str,
    source_dataset: str,
    batch_id: str,
    ingested_at: datetime,
) -> pa.Table:
    """Append standardized ingestion metadata to an Arrow table."""

    conflicting_columns = set(
        table.column_names
    ).intersection(METADATA_COLUMNS)

    if conflicting_columns:
        raise SchemaValidationError(
            f"Metadata column conflict: {conflicting_columns}"
        )

    if ingested_at.utcoffset() is None:
        raise SchemaValidationError(
            "Ingestion timestamp must be timezone-aware"
        )

    ingested_at = ingested_at.astimezone(UTC)
    row_count = table.num_rows

    metadata = {
        "_source_system": pa.array(
            [source_system] * row_count,
            type=pa.string(),
        ),
        "_source_dataset": pa.array(
            [source_dataset] * row_count,
            type=pa.string(),
        ),
        "_ingested_at": pa.array(
            [ingested_at] * row_count,
            type=pa.timestamp("us", tz="UTC"),
        ),
        "_batch_id": pa.array(
            [batch_id] * row_count,
            type=pa.string(),
        ),
    }

    for column_name, values in metadata.items():
        table = table.append_column(column_name, values)

    logger.info(
        "Metadata added: source=%s dataset=%s rows=%d",
        source_system,
        source_dataset,
        row_count,
    )

    return table


def serialize_parquet(
    table: pa.Table,
    compression: str = "snappy",
) -> bytes:
    """Serialize an Arrow table into compressed Parquet bytes."""

    try:
        buffer = BytesIO()

        pq.write_table(
            table,
            buffer,
            compression=compression,
        )

        content = buffer.getvalue()

    except (pa.ArrowException, ValueError, OSError) as exc:
        raise SerializationError(
            "Parquet serialization failed"
        ) from exc

    logger.info(
        "Parquet serialized: rows=%d columns=%d bytes=%d",
        table.num_rows,
        table.num_columns,
        len(content),
    )

    return content


def deserialize_parquet(content: bytes) -> pa.Table:
    """Read Parquet bytes into an Arrow table."""

    try:
        return pq.read_table(BytesIO(content))

    except (pa.ArrowException, ValueError, OSError) as exc:
        raise SerializationError(
            "Parquet deserialization failed"
        ) from exc