"""Load raw Parquet datasets from the external S3 stage into Snowflake."""

import re
from typing import Any

from cdebite.common.exceptions import LoadingError
from cdebite.loading.snowflake_client import SnowflakeClient


class SnowflakeLoader:
    """Load Parquet datasets into Snowflake RAW tables."""

    SOURCES = {
        "postgres": {
            "users", "restaurants", "orders",
            "order_items", "payments", "couriers",
        },
        "s3": {
            "app_events", "driver_gps_pings",
        },
        "google_sheets": {
            "support_refunds_disputes",
            "restaurant_commission_contracts",
            "marketing_campaigns_promos",
            "courier_shifts_incentives",
        },
    }

    def __init__(
        self,
        client: SnowflakeClient,
        stage: str = "CDEBITE_DB.RAW.CDEBITE_S3_STAGE",
        file_format: str = "CDEBITE_DB.RAW.CDEBITE_PARQUET_FORMAT",
        database: str = "CDEBITE_DB",
        schema: str = "RAW",
    ):
        self.client = client
        self.stage = stage
        self.file_format = file_format
        self.database = database
        self.schema = schema

        for identifier in (
            stage, file_format, database, schema
        ):
            if not re.fullmatch(
                r"[A-Za-z0-9_.]+", identifier
            ):
                raise LoadingError(
                    "Invalid Snowflake object identifier"
                )

    @classmethod
    def configured_datasets(cls) -> dict[str, list[str]]:
        """Return the supported source datasets."""
        return {
            source: sorted(datasets)
            for source, datasets in cls.SOURCES.items()
        }

    def validate_dataset(
        self, source: str, dataset: str
    ) -> None:
        """Reject unknown sources and datasets."""
        if source not in self.SOURCES:
            raise LoadingError("Unknown source system")

        if dataset not in self.SOURCES[source]:
            raise LoadingError("Unknown source dataset")

    def load_dataset(
        self, source: str, dataset: str
    ) -> dict[str, Any]:
        """Infer the Parquet schema and load a staged dataset."""
        self.validate_dataset(source, dataset)

        table = dataset.upper()
        stage_path = f"{source}/{dataset}/"
        target = (
            f"{self.database}.{self.schema}.{table}"
        )
        location = f"@{self.stage}/{stage_path}"

        try:
            self.client.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {target}
                USING TEMPLATE (
                    SELECT ARRAY_AGG(
                        OBJECT_CONSTRUCT(*)
                    )
                    FROM TABLE(
                        INFER_SCHEMA(
                            LOCATION => '{location}',
                            FILE_FORMAT => '{self.file_format}'
                        )
                    )
                )
                """
            )

            result = self.client.execute(
                f"""
                COPY INTO {target}
                FROM {location}
                FILE_FORMAT = (
                    FORMAT_NAME = '{self.file_format}'
                )
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                ON_ERROR = ABORT_STATEMENT
                """
            )

            return {
                "source": source,
                "dataset": dataset,
                "target_table": target,
                "copy_results": result,
            }

        except LoadingError:
            raise
        except Exception as exc:
            raise LoadingError(
                f"Failed loading dataset: {source}/{dataset}"
            ) from exc

    def load_all(
        self, source: str
    ) -> list[dict[str, Any]]:
        """Load every configured dataset for a source."""
        if source not in self.SOURCES:
            raise LoadingError("Unknown source system")

        return [
            self.load_dataset(source, dataset)
            for dataset in sorted(self.SOURCES[source])
        ]
