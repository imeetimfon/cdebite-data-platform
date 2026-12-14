"""Unit tests for CDEBite configuration management."""

import pytest

from cdebite.common import config as config_module
from cdebite.common.config import (
    ConfigurationError,
    get_required_env,
    load_config,
    require_source_transfer_authorization,
)


def test_required_environment_variable(monkeypatch):
    """A configured environment variable should be returned."""
    monkeypatch.setenv("CDEBITE_TEST_VARIABLE", "test-value")

    assert get_required_env("CDEBITE_TEST_VARIABLE") == "test-value"


def test_missing_environment_variable(monkeypatch):
    """A missing required environment variable should fail."""
    monkeypatch.delenv("CDEBITE_TEST_VARIABLE", raising=False)

    with pytest.raises(ConfigurationError):
        get_required_env("CDEBITE_TEST_VARIABLE")


def test_empty_environment_variable(monkeypatch):
    """An empty environment variable should fail."""
    monkeypatch.setenv("CDEBITE_TEST_VARIABLE", "   ")

    with pytest.raises(ConfigurationError):
        get_required_env("CDEBITE_TEST_VARIABLE")


def test_missing_configuration_file(monkeypatch, tmp_path):
    """A nonexistent configuration file should fail."""
    monkeypatch.setattr(
        config_module, "load_dotenv", lambda *args, **kwargs: None
    )

    with pytest.raises(ConfigurationError):
        load_config(tmp_path / "missing.yaml")


def test_invalid_yaml(monkeypatch, tmp_path):
    """Malformed YAML should raise a configuration error."""
    monkeypatch.setattr(
        config_module, "load_dotenv", lambda *args, **kwargs: None
    )

    config_file = tmp_path / "invalid.yaml"
    config_file.write_text("project: [invalid", encoding="utf-8")

    with pytest.raises(ConfigurationError):
        load_config(config_file)


def test_missing_configuration_sections(monkeypatch, tmp_path):
    """Incomplete configuration should fail validation."""
    monkeypatch.setattr(
        config_module, "load_dotenv", lambda *args, **kwargs: None
    )

    config_file = tmp_path / "incomplete.yaml"
    config_file.write_text("project: {}", encoding="utf-8")

    with pytest.raises(ConfigurationError):
        load_config(config_file)


def test_source_transfer_disabled():
    """Disabled source data transfer should be blocked."""
    config = {
        "ingestion": {
            "allow_source_data_transfer": False,
        }
    }

    with pytest.raises(PermissionError):
        require_source_transfer_authorization(config)


def test_source_transfer_enabled():
    """Explicitly enabled source data transfer should be permitted."""
    config = {
        "ingestion": {
            "allow_source_data_transfer": True,
        }
    }

    require_source_transfer_authorization(config)


def test_source_transfer_missing_flag():
    """A missing authorization flag should deny data transfer."""
    config = {"ingestion": {}}

    with pytest.raises(PermissionError):
        require_source_transfer_authorization(config)