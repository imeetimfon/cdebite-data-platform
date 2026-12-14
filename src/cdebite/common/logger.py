"""Shared logging configuration for CDEBite."""

import logging
import time


def configure_logging(level: str = "INFO") -> None:
    """Configure application-wide logging with UTC timestamps."""

    numeric_level = logging.getLevelNamesMapping().get(level.upper())

    if numeric_level is None:
        raise ValueError(f"Invalid logging level: {level}")

    logging.Formatter.converter = time.gmtime

    logging.basicConfig(
        level=numeric_level,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def get_logger(name: str) -> logging.Logger:
    """Return a named application logger."""
    return logging.getLogger(name)