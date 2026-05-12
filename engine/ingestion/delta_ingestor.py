"""Delta source ingestion implementation."""

from __future__ import annotations

from typing import Any

from engine.exceptions import IngestionError
from engine.ingestion.base_ingestor import BaseIngestor
from engine.metadata.models import SourceConfig


class DeltaIngestor(BaseIngestor):
    """Reads Delta sources from a path or table name."""

    def read(self, spark: Any, source: SourceConfig):
        if source.type != "delta":
            raise IngestionError(f"DeltaIngestor cannot read source type: {source.type}")

        reader = spark.read.format("delta")
        for key, value in source.options.items():
            reader = reader.option(key, str(value))

        try:
            if source.path:
                return reader.load(source.path)
            if source.table:
                return spark.table(source.table)
        except Exception as exc:
            raise IngestionError(f"Failed to ingest Delta source: {exc}") from exc

        raise IngestionError("Delta ingestion requires either source.path or source.table")

