import logging

import pytest

from scripts.logging_config import LOG_LEVELS, configure_logging, get_logger


@pytest.mark.parametrize("level", LOG_LEVELS)
def test_configure_logging_accepts_declared_levels(level):
    configure_logging(level)
    assert logging.getLogger().level == getattr(logging, level)


def test_configure_logging_is_case_insensitive():
    configure_logging("debug")
    assert logging.getLogger().level == logging.DEBUG


def test_configure_logging_rejects_unknown_levels():
    with pytest.raises(ValueError, match="Invalid log level"):
        configure_logging("TRACE")


def test_get_logger_returns_named_logger():
    assert get_logger("shopcart.tests").name == "shopcart.tests"
