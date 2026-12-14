"""Unit tests for CDEBite S3 storage utilities."""

from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from cdebite.common.exceptions import StorageError
from cdebite.common.storage import S3Storage


@pytest.fixture
def storage_config():
    """Provide synthetic storage configuration."""
    return {
        "aws": {
            "destination_profile": "test-profile",
            "region": "eu-central-1",
        },
        "destination": {
            "bucket": "test-cdebite-bucket",
            "encryption": "AES256",
        },
    }


@pytest.fixture
def storage(storage_config):
    """Initialize storage with a mocked AWS client."""
    with patch(
        "cdebite.common.storage.boto3.Session"
    ) as mock_session:

        mock_client = MagicMock()
        mock_session.return_value.client.return_value = (
            mock_client
        )

        yield S3Storage(storage_config)


def make_client_error(code, operation):
    """Construct a synthetic AWS client error."""
    return ClientError(
        {
            "Error": {
                "Code": code,
                "Message": "Synthetic AWS error",
            }
        },
        operation,
    )


def test_storage_initialization(storage):
    """Storage should use the configured destination bucket."""
    assert storage.bucket == "test-cdebite-bucket"
    assert storage.encryption == "AES256"


def test_upload_bytes(storage):
    """Uploads should include encryption and object metadata."""
    content = b"synthetic-parquet-content"
    key = "raw/test/data.parquet"

    storage.client.put_object.return_value = {
        "ETag": '"test-etag"',
        "VersionId": "version-001",
    }

    result = storage.upload_bytes(key, content)

    storage.client.put_object.assert_called_once_with(
        Bucket="test-cdebite-bucket",
        Key=key,
        Body=content,
        ContentType="application/octet-stream",
        ServerSideEncryption="AES256",
    )

    assert result["bucket"] == "test-cdebite-bucket"
    assert result["key"] == key
    assert result["size_bytes"] == len(content)
    assert result["etag"] == "test-etag"
    assert result["version_id"] == "version-001"


def test_upload_failure(storage):
    """Failed uploads should raise StorageError."""
    storage.client.put_object.side_effect = make_client_error(
        "AccessDenied",
        "PutObject",
    )

    with pytest.raises(StorageError):
        storage.upload_bytes(
            "raw/test/data.parquet",
            b"test-content",
        )


def test_download_bytes(storage):
    """Downloads should return bytes and close the response body."""
    content = b"synthetic-parquet-content"
    body = BytesIO(content)

    storage.client.get_object.return_value = {
        "Body": body,
    }

    result = storage.download_bytes(
        "raw/test/data.parquet"
    )

    assert result == content
    assert body.closed

    storage.client.get_object.assert_called_once_with(
        Bucket="test-cdebite-bucket",
        Key="raw/test/data.parquet",
    )


def test_download_failure(storage):
    """Failed downloads should raise StorageError."""
    storage.client.get_object.side_effect = make_client_error(
        "NoSuchKey",
        "GetObject",
    )

    with pytest.raises(StorageError):
        storage.download_bytes(
            "raw/test/missing.parquet"
        )


def test_object_exists(storage):
    """An existing S3 object should return True."""
    storage.client.head_object.return_value = {}

    assert storage.object_exists(
        "raw/test/data.parquet"
    ) is True


def test_object_does_not_exist(storage):
    """A missing S3 object should return False."""
    storage.client.head_object.side_effect = make_client_error(
        "404",
        "HeadObject",
    )

    assert storage.object_exists(
        "raw/test/missing.parquet"
    ) is False


def test_object_access_denied(storage):
    """Access-denied errors must not be treated as missing objects."""
    storage.client.head_object.side_effect = make_client_error(
        "403",
        "HeadObject",
    )

    with pytest.raises(StorageError):
        storage.object_exists(
            "raw/test/restricted.parquet"
        )


def test_connection_failure(storage):
    """AWS connection failures should raise StorageError."""
    storage.client.head_object.side_effect = (
        EndpointConnectionError(
            endpoint_url="https://s3.eu-central-1.amazonaws.com"
        )
    )

    with pytest.raises(StorageError):
        storage.object_exists(
            "raw/test/data.parquet"
        )