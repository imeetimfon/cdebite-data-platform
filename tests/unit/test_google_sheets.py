"""Unit tests for Google Sheets extraction and Arrow conversion."""

from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
from googleapiclient.errors import HttpError

from cdebite.common.exceptions import (
    ExtractionError,
    SchemaValidationError,
)
from cdebite.ingestion.google_sheets import (
    GoogleSheetsExtractor,
    normalize_headers,
    rows_to_arrow,
)


def test_normalize_headers():
    assert normalize_headers([" ticket_id ", "status"]) == [
        "ticket_id",
        "status",
    ]


@pytest.mark.parametrize(
    "headers",
    [
        [],
        ["ticket_id", ""],
        ["ticket_id", "ticket_id"],
        ["ticket_id", "   "],
    ],
)
def test_normalize_headers_rejects_invalid_headers(headers):
    with pytest.raises(SchemaValidationError):
        normalize_headers(headers)


def test_rows_to_arrow_converts_values_to_strings():
    table = rows_to_arrow(
        headers=["ticket_id", "amount", "status"],
        rows=[
            ["T001", 2500, "open"],
            ["T002", 3000, "closed"],
        ],
        primary_key="ticket_id",
    )

    assert table.num_rows == 2
    assert table.column_names == [
        "ticket_id",
        "amount",
        "status",
    ]
    assert table.schema == pa.schema(
        [
            ("ticket_id", pa.string()),
            ("amount", pa.string()),
            ("status", pa.string()),
        ]
    )
    assert table.to_pylist() == [
        {
            "ticket_id": "T001",
            "amount": "2500",
            "status": "open",
        },
        {
            "ticket_id": "T002",
            "amount": "3000",
            "status": "closed",
        },
    ]


def test_rows_to_arrow_pads_short_rows_with_nulls():
    table = rows_to_arrow(
        headers=["ticket_id", "status", "comment"],
        rows=[["T001", "open"]],
        primary_key="ticket_id",
    )

    assert table.to_pylist() == [
        {
            "ticket_id": "T001",
            "status": "open",
            "comment": None,
        }
    ]


def test_rows_to_arrow_skips_blank_rows():
    table = rows_to_arrow(
        headers=["ticket_id", "status"],
        rows=[
            ["T001", "open"],
            ["", ""],
            ["T002", "closed"],
        ],
        primary_key="ticket_id",
    )

    assert table.num_rows == 2
    assert table.column("ticket_id").to_pylist() == [
        "T001",
        "T002",
    ]


def test_rows_to_arrow_rejects_missing_primary_key_column():
    with pytest.raises(
        SchemaValidationError,
        match="Primary key not found",
    ):
        rows_to_arrow(
            headers=["ticket_id", "status"],
            rows=[],
            primary_key="contract_id",
        )


def test_rows_to_arrow_rejects_missing_primary_key_value():
    with pytest.raises(
        SchemaValidationError,
        match="Missing primary key",
    ):
        rows_to_arrow(
            headers=["ticket_id", "status"],
            rows=[["", "open"]],
            primary_key="ticket_id",
        )


def test_rows_to_arrow_rejects_rows_wider_than_headers():
    with pytest.raises(
        SchemaValidationError,
        match="exceeds header width",
    ):
        rows_to_arrow(
            headers=["ticket_id", "status"],
            rows=[["T001", "open", "unexpected"]],
            primary_key="ticket_id",
        )


def test_rows_to_arrow_returns_empty_string_columns():
    table = rows_to_arrow(
        headers=["ticket_id", "status"],
        rows=[],
        primary_key="ticket_id",
    )

    assert table.num_rows == 0
    assert table.schema == pa.schema(
        [
            ("ticket_id", pa.string()),
            ("status", pa.string()),
        ]
    )


@pytest.fixture
def extractor_config():
    return {
        "sources": {
            "google_sheets": {
                "credentials_path": "/mock/service-account.json",
                "batch_size": 2,
                "datasets": {
                    "support_refunds_disputes": {
                        "spreadsheet_id": "mock-spreadsheet-id",
                        "worksheet": "Sheet1",
                        "primary_key": "ticket_id",
                    }
                },
            }
        }
    }


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_lists_configured_datasets(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_credentials = MagicMock()

    mock_service_account.Credentials.from_service_account_file.return_value = (
        mock_credentials
    )

    extractor = GoogleSheetsExtractor(extractor_config)

    assert extractor.list_datasets() == [
        "support_refunds_disputes"
    ]

    mock_service_account.Credentials.from_service_account_file.assert_called_once()
    mock_build.assert_called_once()


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_reads_and_batches_worksheet(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    mock_service = MagicMock()
    mock_build.return_value = mock_service

    mock_service.spreadsheets.return_value.values.return_value.get.return_value.execute.return_value = {
        "values": [
            ["ticket_id", "status"],
            ["T001", "open"],
            ["T002", "closed"],
            ["T003", "pending"],
        ]
    }

    extractor = GoogleSheetsExtractor(extractor_config)

    batches = list(
        extractor.extract_batches(
            "support_refunds_disputes"
        )
    )

    assert len(batches) == 2
    assert [batch.num_rows for batch in batches] == [2, 1]

    mock_service.spreadsheets.return_value.values.return_value.get.assert_called_once_with(
        spreadsheetId="mock-spreadsheet-id",
        range="'Sheet1'",
        valueRenderOption="FORMATTED_VALUE",
    )


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_rejects_unconfigured_dataset(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="Unconfigured Google Sheets dataset",
    ):
        list(extractor.extract_batches("unknown_dataset"))


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_rejects_empty_worksheet(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    mock_service = MagicMock()
    mock_build.return_value = mock_service

    mock_service.spreadsheets.return_value.values.return_value.get.return_value.execute.return_value = {
        "values": []
    }

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        SchemaValidationError,
        match="worksheet is empty",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_rejects_invalid_batch_size(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    extractor_config["sources"]["google_sheets"]["batch_size"] = 0

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="batch size must be positive",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )


@patch(
    "cdebite.ingestion.google_sheets.build"
)
@patch(
    "cdebite.ingestion.google_sheets.service_account"
)
def test_extractor_wraps_google_api_errors(
    mock_service_account,
    mock_build,
    extractor_config,
):
    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    mock_service = MagicMock()
    mock_build.return_value = mock_service

    mock_service.spreadsheets.return_value.values.return_value.get.return_value.execute.side_effect = (
        HttpError(
            resp=MagicMock(status=403),
            content=b"Access denied",
        )
    )

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="Google Sheets extraction failed",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )


def test_rows_to_arrow_preserves_original_worksheet_row_numbers():
    """Validation errors should report actual worksheet row numbers."""

    with pytest.raises(
        SchemaValidationError,
        match="Missing primary key at worksheet row 4",
    ):
        rows_to_arrow(
            headers=["ticket_id", "status"],
            rows=[
                ["T001", "open"],
                ["", ""],
                ["", "closed"],
            ],
            primary_key="ticket_id",
        )


@pytest.mark.parametrize(
    "api_exception",
    [
        __import__(
            "google.auth.exceptions",
            fromlist=["GoogleAuthError"],
        ).GoogleAuthError("Synthetic authentication failure"),
        __import__(
            "httplib2.error",
            fromlist=["HttpLib2Error"],
        ).HttpLib2Error("Synthetic transport failure"),
    ],
)
@patch("cdebite.ingestion.google_sheets.build")
@patch("cdebite.ingestion.google_sheets.service_account")
def test_extractor_wraps_authentication_and_transport_errors(
    mock_service_account,
    mock_build,
    extractor_config,
    api_exception,
):
    """Authentication and transport errors should be controlled."""

    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    mock_service = MagicMock()
    mock_build.return_value = mock_service

    mock_service.spreadsheets.return_value.values.return_value.get.return_value.execute.side_effect = (
        api_exception
    )

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="authentication or transport failed",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )


@patch("cdebite.ingestion.google_sheets.build")
@patch("cdebite.ingestion.google_sheets.service_account")
def test_extractor_wraps_initialization_authentication_failure(
    mock_service_account,
    mock_build,
    extractor_config,
):
    """Credential initialization errors should be controlled."""

    from google.auth.exceptions import GoogleAuthError

    mock_service_account.Credentials.from_service_account_file.side_effect = (
        GoogleAuthError("Synthetic credential failure")
    )

    with pytest.raises(
        ExtractionError,
        match="initialization failed",
    ):
        GoogleSheetsExtractor(extractor_config)

    mock_build.assert_not_called()


@pytest.mark.parametrize(
    "response",
    [
        None,
        [],
        {"values": "invalid"},
        {"values": None},
    ],
)
@patch("cdebite.ingestion.google_sheets.build")
@patch("cdebite.ingestion.google_sheets.service_account")
def test_extractor_rejects_malformed_api_responses(
    mock_service_account,
    mock_build,
    extractor_config,
    response,
):
    """Malformed API responses should not cause unhandled errors."""

    mock_service_account.Credentials.from_service_account_file.return_value = (
        MagicMock()
    )

    mock_service = MagicMock()
    mock_build.return_value = mock_service

    mock_service.spreadsheets.return_value.values.return_value.get.return_value.execute.return_value = (
        response
    )

    extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="Invalid Google Sheets response",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )


def test_extractor_rejects_boolean_batch_size(
    extractor_config,
):
    """Boolean values must not be accepted as integer batch sizes."""

    extractor_config["sources"]["google_sheets"]["batch_size"] = True

    with patch(
        "cdebite.ingestion.google_sheets.service_account"
    ) as mock_service_account:
        mock_service_account.Credentials.from_service_account_file.return_value = (
            MagicMock()
        )

        extractor = GoogleSheetsExtractor(extractor_config)

    with pytest.raises(
        ExtractionError,
        match="batch size must be positive",
    ):
        list(
            extractor.extract_batches(
                "support_refunds_disputes"
            )
        )
