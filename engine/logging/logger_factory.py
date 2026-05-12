"""Centralized logging setup for console and file logging."""

from __future__ import annotations

import logging
from logging import LoggerAdapter
from pathlib import Path


class ContextDefaultsFilter(logging.Filter):
    """Adds pipeline context defaults so all log records match the formatter."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "pipeline_name"):
            record.pipeline_name = "-"
        if not hasattr(record, "execution_id"):
            record.execution_id = "-"
        return True


class LoggerFactory:
    """Configures framework loggers with consistent enterprise formatting."""

    _configured = False

    @classmethod
    def configure(cls, log_dir: Path, level: str = "INFO") -> None:
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / "pipeline-framework.log"
        log_level = getattr(logging, level.upper(), logging.INFO)

        formatter = logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s "
            "[pipeline=%(pipeline_name)s execution_id=%(execution_id)s] %(message)s"
        )
        context_filter = ContextDefaultsFilter()

        root = logging.getLogger("pipeline_framework")
        root.setLevel(log_level)
        root.handlers.clear()
        root.propagate = False

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        console_handler.addFilter(context_filter)
        console_handler.setLevel(log_level)

        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        file_handler.addFilter(context_filter)
        file_handler.setLevel(log_level)

        root.addHandler(console_handler)
        root.addHandler(file_handler)
        cls._configured = True

    @classmethod
    def get_logger(
        cls,
        name: str,
        pipeline_name: str | None = None,
        execution_id: str | None = None,
    ) -> LoggerAdapter:
        logger = logging.getLogger(f"pipeline_framework.{name}")
        return LoggerAdapter(
            logger,
            {
                "pipeline_name": pipeline_name or "-",
                "execution_id": execution_id or "-",
            },
        )

