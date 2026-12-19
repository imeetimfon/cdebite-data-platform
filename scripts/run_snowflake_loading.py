"""Command-line interface for Snowflake RAW loading."""

import argparse
import json
import sys

from cdebite.common.exceptions import LoadingError
from cdebite.common.logger import configure_logging, get_logger
from cdebite.loading.snowflake_client import SnowflakeClient
from cdebite.loading.snowflake_loader import SnowflakeLoader

logger = get_logger(__name__)


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Load CDEBite raw Parquet data into Snowflake"
    )
    execution = parser.add_mutually_exclusive_group(
        required=True
    )
    execution.add_argument(
        "--dataset",
        help="Dataset to load, used with --source",
    )
    execution.add_argument(
        "--all",
        action="store_true",
        help="Load all datasets for the selected source",
    )
    execution.add_argument(
        "--list-datasets",
        action="store_true",
        help="List configured datasets",
    )
    execution.add_argument(
        "--check",
        action="store_true",
        help="Validate local Snowflake configuration without connecting",
    )
    parser.add_argument(
        "--source",
        choices=["postgres", "s3", "google_sheets"],
        help="Source system",
    )
    return parser.parse_args()


def main():
    args = parse_arguments()

    try:
        configure_logging("INFO")

        if args.list_datasets:
            print(json.dumps(
                SnowflakeLoader.configured_datasets(),
                indent=2,
            ))
            return 0

        client = SnowflakeClient()

        if args.check:
            client.validate_settings()
            print("Snowflake configuration is valid.")
            return 0

        if not args.source:
            logger.error("--source is required for loading")
            return 2

        loader = SnowflakeLoader(client)

        if args.dataset:
            loader.validate_dataset(args.source, args.dataset)

        results = (
            loader.load_all(args.source)
            if args.all
            else [loader.load_dataset(args.source, args.dataset)]
        )

        print(json.dumps(results, indent=2, default=str))
        return 0

    except LoadingError as exc:
        logger.error("Snowflake loading failed: %s", exc)
        return 1
    except (ValueError, TypeError, OSError) as exc:
        logger.error("Execution failed: %s", type(exc).__name__)
        return 1
    finally:
        if "client" in locals():
            client.close()


if __name__ == "__main__":
    sys.exit(main())
