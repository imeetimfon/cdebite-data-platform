"""Centralized configuration management for CDEBite."""

import os
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class ConfigurationError(Exception):
    """Raised when pipeline configuration is invalid."""


def get_required_env(name: str) -> str:
    """Retrieve a required environment variable."""
    value = os.getenv(name, "").strip()

    if not value:
        raise ConfigurationError(
            f"Required environment variable is missing: {name}"
        )

    return value


def load_config(
    config_path: str | Path | None = None,
    validate_google_sheets: bool = True,
) -> dict[str, Any]:
    """Load and validate pipeline configuration."""

    # Existing environment variables take precedence
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    # Resolve configuration file location
    path = Path(
        config_path
        or os.getenv(
            "PIPELINE_CONFIG_PATH",
            "config/pipeline.yaml",
        )
    )

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    if not path.is_file():
        raise ConfigurationError(
            f"Configuration file not found: {path}"
        )

    try:
        with path.open(encoding="utf-8") as file:
            config = yaml.safe_load(file)
    except yaml.YAMLError as exc:
        raise ConfigurationError(
            "Invalid YAML configuration"
        ) from exc

    if not isinstance(config, dict):
        raise ConfigurationError(
            "Configuration must contain a YAML mapping"
        )

    required_sections = [
        "project",
        "aws",
        "destination",
        "sources",
        "ingestion",
    ]

    for section in required_sections:
        if not isinstance(config.get(section), dict):
            raise ConfigurationError(
                f"Missing or invalid section: {section}"
            )

    # Apply environment-specific overrides
    config["project"]["environment"] = os.getenv(
        "PROJECT_ENV",
        config["project"]["environment"],
    )

    config["aws"]["region"] = os.getenv(
        "AWS_REGION",
        config["aws"]["region"],
    )

    config["aws"]["source_profile"] = os.getenv(
        "AWS_SOURCE_PROFILE",
        config["aws"]["source_profile"],
    )

    config["aws"]["destination_profile"] = os.getenv(
        "AWS_DESTINATION_PROFILE",
        config["aws"]["destination_profile"],
    )

    config["destination"]["bucket"] = os.getenv(
        "DESTINATION_S3_BUCKET",
        config["destination"]["bucket"],
    )

    config["ingestion"]["log_level"] = os.getenv(
        "LOG_LEVEL",
        config["ingestion"]["log_level"],
    ).upper()

    # Fail-closed source data transfer control
    transfer_flag = os.getenv(
        "ALLOW_SOURCE_DATA_TRANSFER", "false"
    ).strip().lower()

    if transfer_flag not in {"true", "false"}:
        raise ConfigurationError(
            "ALLOW_SOURCE_DATA_TRANSFER must be true or false"
        )

    config["ingestion"]["allow_source_data_transfer"] = (
        transfer_flag == "true"
    )

    # Resolve Google Sheets configuration
    google_config = config["sources"]["google_sheets"]

    if validate_google_sheets and google_config.get("enabled", False):
        credentials_path = Path(
            get_required_env(
                google_config["credentials_env"]
            )
        ).expanduser()

        if not credentials_path.is_absolute():
            credentials_path = PROJECT_ROOT / credentials_path

        if not credentials_path.is_file():
            raise ConfigurationError(
                "Google service account credentials file not found"
            )

        google_config["credentials_path"] = str(
            credentials_path
        )

        for dataset in google_config["datasets"].values():
            dataset["spreadsheet_id"] = get_required_env(
                dataset["spreadsheet_id_env"]
            )

    return config


def require_source_transfer_authorization(
    config: dict[str, Any],
) -> None:
    """Block business data transfer unless explicitly enabled."""

    if config["ingestion"].get(
        "allow_source_data_transfer"
    ) is not True:
        raise PermissionError(
            "Source data transfer is disabled."
        )