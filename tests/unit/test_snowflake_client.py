from unittest.mock import MagicMock

import pytest

from cdebite.common.exceptions import LoadingError
from cdebite.loading.snowflake_client import SnowflakeClient


def valid_settings(tmp_path):
    key = tmp_path / "test_key.pem"
    key.write_text("test-key")
    return {
        "SNOWFLAKE_ACCOUNT": "test-account",
        "SNOWFLAKE_USER": "test-user",
        "SNOWFLAKE_ROLE": "test-role",
        "SNOWFLAKE_WAREHOUSE": "test-warehouse",
        "SNOWFLAKE_DATABASE": "test-database",
        "SNOWFLAKE_SCHEMA": "RAW",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
    }


def test_validate_settings_accepts_complete_configuration(tmp_path):
    client = SnowflakeClient(valid_settings(tmp_path))

    client.validate_settings()


def test_validate_settings_rejects_missing_settings():
    client = SnowflakeClient({})

    with pytest.raises(LoadingError, match="Missing Snowflake settings"):
        client.validate_settings()


def test_validate_settings_rejects_missing_key_file(tmp_path):
    settings = valid_settings(tmp_path)
    settings["SNOWFLAKE_PRIVATE_KEY_PATH"] = str(
        tmp_path / "missing.pem"
    )
    client = SnowflakeClient(settings)

    with pytest.raises(LoadingError, match="private key file"):
        client.validate_settings()


def test_execute_returns_empty_list_for_statement_without_result_set(
    tmp_path,
):
    client = SnowflakeClient(valid_settings(tmp_path))
    cursor = MagicMock()
    cursor.description = None
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    client.connection = connection

    result = client.execute("CREATE TABLE TEST (ID NUMBER)")

    assert result == []
    cursor.execute.assert_called_once_with(
        "CREATE TABLE TEST (ID NUMBER)", None
    )
    cursor.fetchall.assert_not_called()


def test_execute_returns_rows_when_result_set_exists(tmp_path):
    client = SnowflakeClient(valid_settings(tmp_path))
    cursor = MagicMock()
    cursor.description = [("CURRENT_DATABASE()",)]
    cursor.fetchall.return_value = [("CDEBITE_DB",)]
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    client.connection = connection

    result = client.execute("SELECT CURRENT_DATABASE()")

    assert result == [("CDEBITE_DB",)]


def test_close_resets_connection(tmp_path):
    client = SnowflakeClient(valid_settings(tmp_path))
    connection = MagicMock()
    client.connection = connection

    client.close()

    connection.close.assert_called_once()
    assert client.connection is None
