"""Command-line execution interface for S3 ingestion."""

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
from cdebite.ingestion.s3_pipeline import S3IngestionPipeline

logger = get_logger(__name__)


def parse_arguments() -> argparse.Namespace:
    """Parse S3 ingestion arguments."""

    parser = argparse.ArgumentParser(
        description="CDEBite S3 ingestion pipeline"
    )

    execution = parser.add_mutually_exclusive_group(required=True)

    execution.add_argument(
        "--dataset",
        type=str,
        help="Ingest one configured S3 dataset",
    )

    execution.add_argument(
        "--all",
        action="store_true",
        help="Ingest all configured S3 datasets",
    )

    execution.add_argument(
        "--list-datasets",
        action="store_true",
        help="List configured S3 datasets",
    )

    execution.add_argument(
        "--check",
        action="store_true",
        help="Check S3 ingestion configuration",
    )

    return parser.parse_args()


def main() -> int:
    """Execute the requested S3 ingestion operation."""

    args = parse_arguments()

    try:
        config = load_config(validate_google_sheets=False)

        configure_logging(config["ingestion"]["log_level"])

        source = config["sources"]["s3"]
        datasets = source["datasets"]

        if args.list_datasets:
            print("Configured S3 datasets:")

            for name, settings in datasets.items():
                print(
                    f"{name}: "
                    f"{settings['extraction_mode']} "
                    f"(prefix: {settings['prefix']})"
                )

            return 0

        if args.check:
            readiness = {
                "source_enabled": source["enabled"],
                "source_bucket": source["bucket"],
                "source_profile": config["aws"]["source_profile"],
                "configured_datasets": len(datasets),
                "dataset_names": list(datasets.keys()),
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
            logger.error("S3 ingestion is disabled")
            return 1

        if args.dataset and args.dataset not in datasets:
            logger.error(
                "Unconfigured S3 dataset: %s",
                args.dataset,
            )
            return 1

        # Authorization must be checked before initializing AWS clients.
        require_source_transfer_authorization(config)

        pipeline = S3IngestionPipeline(config)

        if args.all:
            results = pipeline.ingest_all()
        else:
            results = [
                pipeline.ingest_dataset(args.dataset)
            ]

        print(json.dumps(results, indent=2, default=str))

        return 0

    except PermissionError:
        logger.error("Source data transfer is not authorized")
        return 1

    except ConfigurationError:
        logger.error("Invalid pipeline configuration")
        return 1

    except CDEBiteError as exc:
        logger.error(
            "S3 ingestion execution failed: %s",
            type(exc).__name__,
        )
        return 1

    except (KeyError, ValueError, TypeError, OSError) as exc:
        logger.error("Execution failed: %s", type(exc).__name__)
        return 1

    except Exception as exc:
        logger.error(
            "Unexpected S3 ingestion failure: %s",
            type(exc).__name__,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
