"""PostgreSQL source extraction for CDEBite."""

import json
from typing import Any

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.common.exceptions import ExtractionError
from cdebite.common.logger import get_logger

logger = get_logger(__name__)


class PostgresExtractor:
    """Extract data from the CDEBite PostgreSQL source."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize PostgreSQL extraction configuration."""

        self.config = config
        self.aws_config = config["aws"]
        self.source_config = config["sources"]["postgres"]

        self.schema = self.source_config["schema"]
        self.port = self.source_config["port"]
        self.batch_size = self.source_config["batch_size"]

        self.session = boto3.Session(
            profile_name=self.aws_config["source_profile"],
            region_name=self.aws_config["region"],
        )

        self.ssm = self.session.client(
            "ssm",
            config=Config(
                connect_timeout=15,
                read_timeout=30,
                retries={
                    "max_attempts": 3,
                    "mode": "standard",
                },
            ),
        )

    def get_credentials(self) -> dict[str, Any]:
        """Retrieve database credentials securely from AWS SSM."""

        parameter_name = self.source_config[
            "credentials_parameter"
        ]

        try:
            response = self.ssm.get_parameter(
                Name=parameter_name,
                WithDecryption=True,
            )

            credentials = json.loads(
                response["Parameter"]["Value"]
            )

        except (
            ClientError,
            BotoCoreError,
            KeyError,
            ValueError,
        ) as exc:
            raise ExtractionError(
                "PostgreSQL credential retrieval failed"
            ) from exc

        if not isinstance(credentials, dict):
            raise ExtractionError(
                "Invalid database credential structure"
            )

        required_fields = (
            "host",
            "username",
            "password",
            "database_name",
        )

        for field in required_fields:
            value = credentials.get(field)

            if not isinstance(value, str) or not value.strip():
                raise ExtractionError(
                    f"Missing or invalid credential field: {field}"
                )

        logger.info(
            "PostgreSQL credentials retrieved successfully"
        )

        return credentials

    def connect(self) -> psycopg.Connection:
        """Establish a read-only PostgreSQL connection."""

        credentials = self.get_credentials()
        connection = None

        try:
            connection = psycopg.connect(
                host=credentials["host"],
                port=self.port,
                dbname=credentials["database_name"],
                user=credentials["username"],
                password=credentials["password"],
                sslmode="require",
                connect_timeout=15,
                autocommit=True,
            )

            with connection.cursor() as cursor:
                cursor.execute(
                    "SET default_transaction_read_only = on"
                )
                cursor.execute(
                    "SET statement_timeout = '60s'"
                )
                cursor.execute(
                    "SET TIME ZONE 'UTC'"
                )

        except psycopg.Error:
            if connection is not None:
                connection.close()

            # Avoid exposing connection details in error messages.
            raise ExtractionError(
                "PostgreSQL connection failed"
            ) from None

        logger.info(
            "Read-only PostgreSQL connection established"
        )

        return connection

    def test_connection(self) -> dict[str, Any]:
        """Validate database connectivity and session settings."""

        try:
            with (
                self.connect() as connection,
                connection.cursor() as cursor,
            ):
                cursor.execute(
                    """
                    SELECT
                        current_database(),
                        current_setting('server_version'),
                        current_setting(
                            'default_transaction_read_only'
                        ),
                        current_setting('TimeZone'),
                        current_setting('statement_timeout')
                    """
                )

                result = cursor.fetchone()

        except psycopg.Error:
            raise ExtractionError(
                "PostgreSQL connectivity validation failed"
            ) from None

        if result is None:
            raise ExtractionError(
                "PostgreSQL validation returned no results"
            )

        return {
            "database": result[0],
            "server_version": result[1],
            "read_only": result[2],
            "timezone": result[3],
            "statement_timeout": result[4],
            "schema": self.schema,
            "batch_size": self.batch_size,
        }