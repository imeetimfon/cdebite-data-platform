"""Unit tests for the S3 ingestion CLI."""

import json
import sys
from unittest.mock import MagicMock, patch

import pytest
from scripts import run_s3_ingestion


@pytest.fixture
def config():
    """Provide synthetic S3 CLI configuration."""

    return {
        "ingestion": {
            "log_level": "INFO",
            "allow_source_data_transfer": False,
        },
        "aws": {
            "source_profile": "test-source-profile",
            "destination_profile": "test-destination-profile",
            "region": "eu-central-1",
        },
        "destination": {
            "bucket": "test-cdebite-bucket",
        },
        "sources": {
            "s3": {
                "enabled": True,
                "bucket": "test-source-bucket",
                "datasets": {
                    "app_events": {
                        "prefix": "cdebite/app_events/",
                        "primary_key": "event_id",
                        "extraction_mode": "incremental",
                    },
                    "driver_gps_pings": {
                        "prefix": "cdebite/driver_gps_pings/",
                        "primary_key": "ping_id",
                        "extraction_mode": "incremental",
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
        ["run_s3_ingestion.py", *arguments],
    )

    return run_s3_ingestion.main()


def test_check_displays_readiness_without_initializing_pipeline(
    config, monkeypatch, capsys
):
    """Readiness checks must not initialize external clients."""

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
    ) as pipeline:
        result = run_cli(monkeypatch, ["--check"])

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert output["source_enabled"] is True
    assert output["source_bucket"] == "test-source-bucket"
    assert output["configured_datasets"] == 2
    assert output["source_transfer_authorized"] is False

    pipeline.assert_not_called()


def test_list_datasets_without_initializing_pipeline(
    config, monkeypatch, capsys
):
    """Listing datasets must not initialize external clients."""

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
    ) as pipeline:
        result = run_cli(monkeypatch, ["--list-datasets"])

    output = capsys.readouterr().out

    assert result == 0
    assert "app_events" in output
    assert "driver_gps_pings" in output

    pipeline.assert_not_called()


@pytest.mark.parametrize(
    "arguments",
    [
        ["--dataset", "app_events"],
        ["--all"],
    ],
)
def test_transfer_disabled_blocks_pipeline_initialization(
    config, monkeypatch, arguments
):
    """Unauthorized transfer must fail before pipeline initialization."""

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
    ) as pipeline:
        result = run_cli(monkeypatch, arguments)

    assert result == 1
    pipeline.assert_not_called()


def test_single_dataset_ingestion(
    config, monkeypatch, capsys
):
    """A configured dataset should be ingested successfully."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    expected_result = {
        "source_system": "s3",
        "source_dataset": "app_events",
        "record_count": 10,
        "status": "SUCCESS",
    }

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_dataset.return_value = expected_result

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
        return_value=pipeline_instance,
    ) as pipeline:
        result = run_cli(
            monkeypatch,
            ["--dataset", "app_events"],
        )

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert output[0]["status"] == "SUCCESS"

    pipeline.assert_called_once_with(config)
    pipeline_instance.ingest_dataset.assert_called_once_with(
        "app_events"
    )


def test_all_dataset_ingestion(
    config, monkeypatch, capsys
):
    """The all option should invoke bulk ingestion."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    expected_results = [
        {
            "source_dataset": "app_events",
            "status": "SUCCESS",
        },
        {
            "source_dataset": "driver_gps_pings",
            "status": "SUCCESS",
        },
    ]

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_all.return_value = expected_results

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
        return_value=pipeline_instance,
    ) as pipeline:
        result = run_cli(monkeypatch, ["--all"])

    output = json.loads(capsys.readouterr().out)

    assert result == 0
    assert len(output) == 2

    pipeline.assert_called_once_with(config)
    pipeline_instance.ingest_all.assert_called_once()


def test_unconfigured_dataset_is_rejected(
    config, monkeypatch
):
    """Unknown datasets must be rejected before pipeline creation."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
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
    """Disabled S3 sources must not initialize clients."""

    config["sources"]["s3"]["enabled"] = False

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
    ) as pipeline:
        result = run_cli(monkeypatch, ["--all"])

    assert result == 1
    pipeline.assert_not_called()


def test_pipeline_error_returns_nonzero(
    config, monkeypatch
):
    """Pipeline errors should produce a nonzero exit status."""

    config["ingestion"]["allow_source_data_transfer"] = True

    monkeypatch.setattr(
        run_s3_ingestion,
        "load_config",
        lambda *args, **kwargs: config,
    )

    pipeline_instance = MagicMock()
    pipeline_instance.ingest_dataset.side_effect = RuntimeError(
        "Synthetic failure"
    )

    with patch.object(
        run_s3_ingestion,
        "S3IngestionPipeline",
        return_value=pipeline_instance,
    ):
        result = run_cli(
            monkeypatch,
            ["--dataset", "app_events"],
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
