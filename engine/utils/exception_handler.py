"""Centralized exception logging utilities."""

from __future__ import annotations

import logging


class ExceptionHandler:
    """Logs exceptions in a consistent format before they are re-raised."""

    @staticmethod
    def log_and_raise(
        logger: logging.LoggerAdapter,
        message: str,
        exc: Exception,
    ) -> None:
        logger.exception("%s: %s", message, exc)
        raise exc

