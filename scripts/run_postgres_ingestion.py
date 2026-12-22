"""Command-line execution interface for PostgreSQL ingestion."""

import argparse
import json
import sys

from cdebite.common.config import (
    ConfigurationError,
    load_config,
    require_source_transfer_authorization,
)
from cdebite.common.exceptions import CDEBiteError
from cdebite.common.logger import configure_logging, get_logger
from cdebite.ingestion.postgres_pipeline import (
    PostgresIngestionPipeline,
)

logger = get_logger(__name__)


def parse_arguments() -> argparse.Namespace:
    """Parse command-line ingestion arguments."""

    parser = argparse.ArgumentParser(
        description="CDEBite PostgreSQL ingestion pipeline"
    )

    execution = parser.add_mutually_exclusive_group(
        required=True
    )

    execution.add_argument(
        "--table",
        type=str,
        help="Ingest one configured PostgreSQL table",
    )

    execution.add_argument(
        "--all",
        action="store_true",
        help="Ingest all configured PostgreSQL tables",
    )

    execution.add_argument(
        "--list-tables",
        action="store_true",
        help="List configured PostgreSQL source tables",
    )

    execution.add_argument(
        "--check",
        action="store_true",
        help="Check ingestion configuration and readiness",
    )

    return parser.parse_args()


def main() -> int:
    """Execute the requested PostgreSQL operation."""

    args = parse_arguments()

    try:
        config = load_config()

        configure_logging(
            config["ingestion"]["log_level"]
        )

        source = config["sources"]["postgres"]
        tables = source["tables"]

        if args.list_tables:
            print("Configured PostgreSQL tables:")

            for name, settings in tables.items():
                print(
                    f"{name}: "
                    f"{settings['extraction_mode']}"
                )

            return 0

        if args.check:
            readiness = {
                "source_enabled": source["enabled"],
                "source_schema": source["schema"],
                "source_profile": (
                    config["aws"]["source_profile"]
                ),
                "destination_profile": (
                    config["aws"]["destination_profile"]
                ),
                "destination_bucket": (
                    config["destination"]["bucket"]
                ),
                "batch_size": source["batch_size"],
                "configured_tables": len(tables),
                "source_transfer_authorized": (
                    config["ingestion"][
                        "allow_source_data_transfer"
                    ]
                ),
            }

            print(json.dumps(readiness, indent=2))

            return 0

        if not source["enabled"]:
            logger.error(
                "PostgreSQL ingestion is disabled"
            )
            return 1

        if args.table and args.table not in tables:
            logger.error(
                "Unconfigured source table: %s",
                args.table,
            )
            return 1

        require_source_transfer_authorization(config)

        pipeline = PostgresIngestionPipeline(config)

        if args.all:
            results = pipeline.ingest_all()
        else:
            results = [
                pipeline.ingest_table(args.table)
            ]

        print(
            json.dumps(
                results,
                indent=2,
                default=str,
            )
        )

        return 0

    except PermissionError:
        logger.error(
            "Source data transfer is not authorized"
        )
        return 1

    except ConfigurationError:
        logger.error(
            "Invalid pipeline configuration"
        )
        return 1

    except CDEBiteError as exc:
        logger.exception(
            "PostgreSQL ingestion execution failed: %s: %s",
            type(exc).__name__,
            exc,
        )
        return 1

    except (KeyError, ValueError, TypeError, OSError) as exc:
        logger.error(
            "Execution failed: %s",
            type(exc).__name__,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())