"""Read-only Google Sheets extraction and Arrow record conversion."""

from collections.abc import Iterator, Sequence
from typing import Any

import pyarrow as pa
from google.auth.exceptions import GoogleAuthError
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from httplib2.error import HttpLib2Error

from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.common.logger import get_logger

logger = get_logger(__name__)

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly"
]


def normalize_headers(headers: Sequence[Any]) -> list[str]:
    """Validate and normalize worksheet column headers."""

    if not headers:
        raise SchemaValidationError(
            "Google Sheets worksheet has no header row"
        )

    normalized = [
        str(header).strip()
        for header in headers
    ]

    if any(not header for header in normalized):
        raise SchemaValidationError(
            "Google Sheets contains an empty column header"
        )

    if len(normalized) != len(set(normalized)):
        raise SchemaValidationError(
            "Google Sheets contains duplicate column headers"
        )

    return normalized


def rows_to_arrow(
    headers: Sequence[Any],
    rows: Sequence[Sequence[Any]],
    primary_key: str,
) -> pa.Table:
    """Convert worksheet rows into a validated Arrow table."""

    column_names = normalize_headers(headers)

    if primary_key not in column_names:
        raise SchemaValidationError(
            f"Primary key not found in worksheet: {primary_key}"
        )

    normalized_rows = []

    for row_number, row in enumerate(rows, start=2):
        if len(row) > len(column_names):
            raise SchemaValidationError(
                f"Worksheet row {row_number} exceeds header width"
            )

        values = list(row) + [
            None
        ] * (len(column_names) - len(row))

        if not any(
            value is not None and str(value).strip()
            for value in values
        ):
            continue

        normalized_rows.append((row_number, values))

    if not normalized_rows:
        arrays = [
            pa.array([], type=pa.string())
            for _ in column_names
        ]

        return pa.Table.from_arrays(
            arrays,
            names=column_names,
        )

    columns = {
        name: []
        for name in column_names
    }

    primary_key_index = column_names.index(
        primary_key
    )

    for row_number, row in normalized_rows:
        key_value = row[primary_key_index]

        if key_value is None or not str(key_value).strip():
            raise SchemaValidationError(
                f"Missing primary key at worksheet row {row_number}"
            )

        for index, name in enumerate(column_names):
            value = row[index]

            columns[name].append(
                None
                if value is None or not str(value).strip()
                else str(value)
            )

    try:
        table = pa.table(
            {
                name: pa.array(
                    values,
                    type=pa.string(),
                )
                for name, values in columns.items()
            }
        )

        table.validate(full=True)

    except (
        pa.ArrowException,
        TypeError,
        ValueError,
    ) as exc:
        raise SchemaValidationError(
            "Google Sheets record conversion failed"
        ) from exc

    return table


class GoogleSheetsExtractor:
    """Extract configured worksheets using read-only API access."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize Google Sheets API access."""

        self.config = config
        self.source_config = config["sources"]["google_sheets"]

        credentials_path = self.source_config[
            "credentials_path"
        ]

        try:
            credentials = (
                service_account.Credentials
                .from_service_account_file(
                    credentials_path,
                    scopes=SCOPES,
                )
            )

            self.service = build(
                "sheets",
                "v4",
                credentials=credentials,
                cache_discovery=False,
            )

        except (OSError, ValueError, GoogleAuthError, HttpLib2Error) as exc:
            raise ExtractionError(
                "Google service account initialization failed"
            ) from exc

    def list_datasets(self) -> list[str]:
        """Return configured Google Sheets dataset names."""

        return list(
            self.source_config["datasets"]
        )

    def extract_batches(
        self,
        dataset_name: str,
    ) -> Iterator[pa.Table]:
        """Extract a worksheet and yield controlled Arrow batches."""

        datasets = self.source_config["datasets"]

        if dataset_name not in datasets:
            raise ExtractionError(
                f"Unconfigured Google Sheets dataset: {dataset_name}"
            )

        dataset = datasets[dataset_name]
        spreadsheet_id = dataset["spreadsheet_id"]
        worksheet = dataset["worksheet"]
        primary_key = dataset["primary_key"]

        batch_size = self.source_config.get(
            "batch_size",
            5000,
        )

        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ExtractionError(
                "Google Sheets batch size must be positive"
            )

        worksheet_range = (
            f"'{worksheet.replace(chr(39), chr(39) * 2)}'"
        )

        try:
            response = (
                self.service.spreadsheets()
                .values()
                .get(
                    spreadsheetId=spreadsheet_id,
                    range=worksheet_range,
                    valueRenderOption="FORMATTED_VALUE",
                )
                .execute(num_retries=3)
            )

        except HttpError:
            raise ExtractionError(
                f"Google Sheets extraction failed: {dataset_name}"
            ) from None

        except (GoogleAuthError, HttpLib2Error, OSError):
            raise ExtractionError(
                f"Google Sheets authentication or transport failed: "
                f"{dataset_name}"
            ) from None

        if not isinstance(response, dict):
            raise ExtractionError(
                f"Invalid Google Sheets response: {dataset_name}"
            )

        values = response.get("values", [])

        if not isinstance(values, list):
            raise ExtractionError(
                f"Invalid Google Sheets response: {dataset_name}"
            )

        if not values:
            raise SchemaValidationError(
                f"Google Sheets worksheet is empty: {dataset_name}"
            )

        headers = normalize_headers(values[0])
        rows = values[1:]

        logger.info(
            "Google Sheets response received: "
            "dataset=%s columns=%d rows=%d",
            dataset_name,
            len(headers),
            len(rows),
        )

        for start in range(0, len(rows), batch_size):
            batch_rows = rows[
                start:start + batch_size
            ]

            table = rows_to_arrow(
                headers=headers,
                rows=batch_rows,
                primary_key=primary_key,
            )

            if table.num_rows:
                logger.info(
                    "Google Sheets batch extracted: "
                    "dataset=%s records=%d",
                    dataset_name,
                    table.num_rows,
                )

                yield table
