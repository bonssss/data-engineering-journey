"""Structured logging setup shared by the pipeline entrypoints."""

from __future__ import annotations

import logging

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


def configure_logging(level: str = "INFO") -> None:
    """Configure the root logger. Invalid levels raise ``ValueError``."""
    name = str(level).upper()
    if name not in LOG_LEVELS:
        raise ValueError(f"Invalid log level {level!r}; expected one of {LOG_LEVELS}")
    logging.basicConfig(level=getattr(logging, name), format=LOG_FORMAT, force=True)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
