"""Databricks notebook orchestration adapter."""

from __future__ import annotations

from typing import Any


class NotebookOrchestrator:
    """Thin wrapper around dbutils.notebook for Databricks workflows."""

    def __init__(self, dbutils: Any) -> None:
        self.dbutils = dbutils

    def run(
        self,
        notebook_path: str,
        timeout_seconds: int = 3600,
        arguments: dict[str, str] | None = None,
    ) -> str:
        return self.dbutils.notebook.run(
            notebook_path,
            timeout_seconds,
            arguments or {},
        )

