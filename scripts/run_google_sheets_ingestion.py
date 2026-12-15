"""Command-line execution interface for Google Sheets ingestion."""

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
from cdebite.ingestion.google_sheets_pipeline import (
    GoogleSheetsIngestionPipeline,
)

logger = get_logger(__name__)

READONLY_SCOPE = (
    "https://www.googleapis.com/auth/spreadsheets.readonly"
)


def parse_arguments() -> argparse.Namespace:
    """Parse Google Sheets ingestion arguments."""

    parser = argparse.ArgumentParser(
        description="CDEBite Google Sheets ingestion pipeline"
    )

    execution = parser.add_mutually_exclusive_group(
        required=True
    )

    execution.add_argument(
        "--dataset",
        type=str,
        help="Ingest one configured Google Sheets dataset",
    )

    execution.add_argument(
        "--all",
        action="store_true",
        help="Ingest all configured Google Sheets datasets",
    )

    execution.add_argument(
        "--list-datasets",
        action="store_true",
        help="List configured Google Sheets datasets",
    )

    execution.add_argument(
        "--check",
        action="store_true",
        help="Check Google Sheets ingestion configuration",
    )

    return parser.parse_args()


def main() -> int:
    """Execute the requested Google Sheets operation."""

    args = parse_arguments()

    try:
        config = load_config()

        configure_logging(
            config["ingestion"]["log_level"]
        )

        source = config["sources"]["google_sheets"]
        datasets = source["datasets"]

        if args.list_datasets:
            print("Configured Google Sheets datasets:")

            for name, settings in datasets.items():
                print(
                    f"{name}: "
                    f"{settings['extraction_mode']}"
                )

            return 0

        if args.check:
            readiness = {
                "source_enabled": source["enabled"],
                "configured_datasets": len(datasets),
                "dataset_names": list(datasets.keys()),
                "credentials_configured": bool(
                    source.get("credentials_path")
                ),
                "authentication_scope": READONLY_SCOPE,
                "destination_profile": (
                    config["aws"]["destination_profile"]
                ),
                "destination_bucket": (
                    config["destination"]["bucket"]
                ),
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
                "Google Sheets ingestion is disabled"
            )
            return 1

        if args.dataset and args.dataset not in datasets:
            logger.error(
                "Unconfigured Google Sheets dataset: %s",
                args.dataset,
            )
            return 1

        # Authorization must be checked before initializing
        # Google API and AWS clients.
        require_source_transfer_authorization(config)

        pipeline = GoogleSheetsIngestionPipeline(config)

        if args.all:
            results = pipeline.ingest_all()
        else:
            results = [
                pipeline.ingest_dataset(args.dataset)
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
        logger.error(
            "Google Sheets ingestion execution failed: %s",
            type(exc).__name__,
        )
        return 1

    except (KeyError, ValueError, TypeError, OSError) as exc:
        logger.error(
            "Execution failed: %s",
            type(exc).__name__,
        )
        return 1

    except Exception as exc:
        logger.error(
            "Unexpected Google Sheets ingestion failure: %s",
            type(exc).__name__,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
