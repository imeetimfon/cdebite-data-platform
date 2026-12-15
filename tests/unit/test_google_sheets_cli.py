"""Unit tests for the Google Sheets ingestion CLI."""

import json
import sys
from unittest.mock import MagicMock, patch

import pytest
from scripts import run_google_sheets_ingestion


@pytest.fixture
def config():
    """Provide synthetic Google Sheets CLI configuration."""

    return {
        "ingestion": {
            "log_level": "INFO",
            "allow_source_data_transfer": False,
        },
        "aws": {
            "destination_profile": "test-profile",
            "region": "eu-central-1",
        },
        "destination": {
            "bucket": "test-cdebite-bucket",
        },
        "sources": {
            "google_sheets": {
                "enabled": True,
                "credentials_path": "/mock/service-account.json",
                "datasets": {
                    "support_refunds_disputes": {
                        "extraction_mode": "snapshot",
                    },
                    "restaurant_commission_contracts": {
                        "extraction_mode": "snapshot",
                    },
                },
            },
        },
    }


def run_cli(monkeypatch, arguments):
    """Set command-line arguments and execute the CLI."""

    monkeypatch.setattr(
        sys,
        "argv",
        ["run_google_sheets_ingestion.py", *arguments],
    )

    return run_google_sheets_ingestion.main()


def test_check_displays_readiness_without_initializing_pipeline(
    config, monkeypatch, capsys
):
    """Readiness checks must not initialize external clients."""

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
    ) as pipeline:
        result = run_cli(monkeypatch, ["--check"])

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert output["source_enabled"] is True
    assert output["configured_datasets"] == 2
    assert output["credentials_configured"] is True
    assert output["source_transfer_authorized"] is False

    pipeline.assert_not_called()


def test_list_datasets_without_initializing_pipeline(
    config, monkeypatch, capsys
):
    """Listing datasets must not initialize external clients."""

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            ["--list-datasets"],
        )

    output = capsys.readouterr().out

    assert result == 0
    assert "support_refunds_disputes" in output
    assert "restaurant_commission_contracts" in output

    pipeline.assert_not_called()


def test_transfer_disabled_blocks_pipeline_initialization(
    config, monkeypatch
):
    """Unauthorized transfer must fail before client initialization."""

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            ["--dataset", "support_refunds_disputes"],
        )

    assert result == 1
    pipeline.assert_not_called()


def test_single_dataset_ingestion(
    config, monkeypatch, capsys
):
    """A configured dataset should be ingested successfully."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    expected_result = {
        "source_system": "google_sheets",
        "source_dataset": "support_refunds_disputes",
        "record_count": 10,
        "status": "SUCCESS",
    }

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_dataset.return_value = (
        expected_result
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
        return_value=pipeline_instance,
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            [
                "--dataset",
                "support_refunds_disputes",
            ],
        )

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert output[0]["status"] == "SUCCESS"

    pipeline.assert_called_once_with(config)
    pipeline_instance.ingest_dataset.assert_called_once_with(
        "support_refunds_disputes"
    )


def test_all_dataset_ingestion(
    config, monkeypatch, capsys
):
    """The all option should invoke bulk ingestion."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    expected_results = [
        {
            "source_dataset": "support_refunds_disputes",
            "status": "SUCCESS",
        },
        {
            "source_dataset": "restaurant_commission_contracts",
            "status": "SUCCESS",
        },
    ]

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_all.return_value = (
        expected_results
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
        return_value=pipeline_instance,
    ):
        result = run_cli(monkeypatch, ["--all"])

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert len(output) == 2

    pipeline_instance.ingest_all.assert_called_once()


def test_unconfigured_dataset_is_rejected(
    config, monkeypatch
):
    """Unknown datasets must be rejected before pipeline creation."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            ["--dataset", "unknown_dataset"],
        )

    assert result == 1
    pipeline.assert_not_called()


def test_disabled_source_is_rejected(
    config, monkeypatch
):
    """Disabled Google Sheets sources must not initialize clients."""

    config["sources"]["google_sheets"]["enabled"] = False

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            ["--all"],
        )

    assert result == 1
    pipeline.assert_not_called()


def test_pipeline_error_returns_nonzero(
    config, monkeypatch
):
    """Pipeline errors should produce a nonzero exit status."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_google_sheets_ingestion,
        "load_config",
        lambda: config,
    )

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_dataset.side_effect = (
        RuntimeError("Synthetic failure")
    )

    with patch.object(
        run_google_sheets_ingestion,
        "GoogleSheetsIngestionPipeline",
        return_value=pipeline_instance,
    ):
        result = run_cli(
            monkeypatch,
            [
                "--dataset",
                "support_refunds_disputes",
            ],
        )

    assert result == 1


def test_mutually_exclusive_arguments(monkeypatch):
    """Only one execution option should be accepted."""

    with pytest.raises(SystemExit) as exc_info:
        run_cli(
            monkeypatch,
            ["--all", "--check"],
        )

    assert exc_info.value.code == 2
