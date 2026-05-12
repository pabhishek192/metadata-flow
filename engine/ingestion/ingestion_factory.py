"""Factory for resolving ingestion implementations from metadata."""

from __future__ import annotations

from engine.exceptions import IngestionError
from engine.ingestion.base_ingestor import BaseIngestor
from engine.ingestion.delta_ingestor import DeltaIngestor
from engine.ingestion.file_ingestor import FileIngestor


class IngestionFactory:
    """Maps source types to reusable ingestion classes."""

    @staticmethod
    def create(source_type: str) -> BaseIngestor:
        normalized = source_type.lower()
        if normalized in FileIngestor.SUPPORTED_TYPES:
            return FileIngestor()
        if normalized == "delta":
            return DeltaIngestor()
        raise IngestionError(f"No ingestor registered for source type: {source_type}")

