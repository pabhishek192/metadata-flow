"""File-based source ingestion implementations."""

from __future__ import annotations

from typing import Any

from engine.exceptions import IngestionError
from engine.ingestion.base_ingestor import BaseIngestor
from engine.metadata.models import SourceConfig


class FileIngestor(BaseIngestor):
    """Reads CSV, JSON, and Parquet files based on source metadata."""

    SUPPORTED_TYPES = {"csv", "json", "parquet"}

    def read(self, spark: Any, source: SourceConfig):
        if source.type not in self.SUPPORTED_TYPES:
            raise IngestionError(f"Unsupported file source type: {source.type}")
        if not source.path:
            raise IngestionError(f"Source path is required for {source.type} ingestion")

        reader = spark.read.format(source.type)

        for key, value in source.options.items():
            reader = reader.option(key, str(value))

        if source.schema:
            reader = reader.schema(source.schema)

        try:
            return reader.load(source.path)
        except Exception as exc:
            raise IngestionError(
                f"Failed to ingest {source.type} source at {source.path}: {exc}"
            ) from exc

