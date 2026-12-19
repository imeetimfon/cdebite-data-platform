"""Snowflake connection management using key-pair authentication."""

import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from cdebite.common.exceptions import LoadingError


class SnowflakeClient:
    """Manage Snowflake connections and SQL execution."""

    REQUIRED_SETTINGS = (
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_SCHEMA",
        "SNOWFLAKE_PRIVATE_KEY_PATH",
    )

    def __init__(self, settings: dict[str, str] | None = None):
        if settings is None:
            project_root = Path(__file__).resolve().parents[3]
            load_dotenv(project_root / ".env", override=False)
            self.settings = {
                name: os.getenv(name, "").strip()
                for name in self.REQUIRED_SETTINGS
            }
        else:
            self.settings = dict(settings)

        self.connection = None

    def validate_settings(self) -> None:
        """Validate connection settings and private key availability."""
        missing = [
            name for name in self.REQUIRED_SETTINGS
            if not self.settings.get(name)
        ]

        if missing:
            raise LoadingError(
                "Missing Snowflake settings: " + ", ".join(missing)
            )

        key_path = Path(
            self.settings["SNOWFLAKE_PRIVATE_KEY_PATH"]
        ).expanduser()

        if not key_path.is_file():
            raise LoadingError(
                "Snowflake private key file was not found"
            )

    def connect(self) -> Any:
        """Establish a key-pair authenticated connection."""
        if self.connection is not None:
            return self.connection

        self.validate_settings()

        try:
            import snowflake.connector

            self.connection = snowflake.connector.connect(
                account=self.settings["SNOWFLAKE_ACCOUNT"],
                user=self.settings["SNOWFLAKE_USER"],
                role=self.settings["SNOWFLAKE_ROLE"],
                warehouse=self.settings["SNOWFLAKE_WAREHOUSE"],
                database=self.settings["SNOWFLAKE_DATABASE"],
                schema=self.settings["SNOWFLAKE_SCHEMA"],
                private_key_file=str(
                    Path(
                        self.settings["SNOWFLAKE_PRIVATE_KEY_PATH"]
                    ).expanduser()
                ),
                login_timeout=30,
                network_timeout=30,
            )
            return self.connection

        except LoadingError:
            raise
        except Exception as exc:
            raise LoadingError(
                "Unable to establish Snowflake connection"
            ) from exc

    def execute(
        self,
        sql: str,
        parameters: tuple | None = None,
    ) -> list[tuple]:
        """Execute SQL and return fetched rows."""
        connection = self.connect()

        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                return cursor.fetchall() if cursor.description else []
        except Exception as exc:
            raise LoadingError(
                "Snowflake SQL execution failed"
            ) from exc

    def close(self) -> None:
        """Close the active connection."""
        if self.connection is not None:
            try:
                self.connection.close()
            finally:
                self.connection = None

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
