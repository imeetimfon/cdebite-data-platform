"""Unit tests for Snowflake RAW loading."""

from unittest.mock import Mock

import pytest

from cdebite.common.exceptions import LoadingError
from cdebite.loading.snowflake_loader import SnowflakeLoader


@pytest.fixture
def client():
    return Mock()


@pytest.fixture
def loader(client):
    return SnowflakeLoader(client)


def test_load_dataset_infers_schema_and_copies_data(
    loader, client
):
    client.execute.side_effect = [[], [("LOADED", 10)]]

    result = loader.load_dataset("s3", "app_events")

    assert result["target_table"] == (
        "CDEBITE_DB.RAW.APP_EVENTS"
    )
    assert result["copy_results"] == [("LOADED", 10)]
    assert client.execute.call_count == 2

    create_sql = client.execute.call_args_list[0].args[0]
    copy_sql = client.execute.call_args_list[1].args[0]

    assert "INFER_SCHEMA" in create_sql
    assert "@CDEBITE_DB.RAW.CDEBITE_S3_STAGE/s3/app_events/" in create_sql
    assert "COPY INTO" in copy_sql
    assert "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE" in copy_sql
    assert "ON_ERROR = ABORT_STATEMENT" in copy_sql


def test_load_all_processes_every_s3_dataset(loader, client):
    client.execute.return_value = []

    results = loader.load_all("s3")

    assert len(results) == 2
    assert client.execute.call_count == 4


def test_unknown_source_rejected(loader, client):
    with pytest.raises(LoadingError, match="Unknown source"):
        loader.load_dataset("unknown", "app_events")

    client.execute.assert_not_called()


def test_unknown_dataset_rejected(loader, client):
    with pytest.raises(LoadingError, match="Unknown source dataset"):
        loader.load_dataset("s3", "unknown")

    client.execute.assert_not_called()


def test_invalid_identifier_rejected(client):
    with pytest.raises(LoadingError):
        SnowflakeLoader(
            client,
            stage="CDEBITE_DB.RAW.STAGE; DROP TABLE USERS",
        )


def test_copy_failure_wrapped_as_loading_error(
    loader, client
):
    client.execute.side_effect = [[], RuntimeError("failure")]

    with pytest.raises(LoadingError, match="Failed loading dataset"):
        loader.load_dataset("s3", "app_events")
