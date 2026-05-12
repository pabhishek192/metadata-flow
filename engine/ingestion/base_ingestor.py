"""Base contract for source ingestion implementations."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from engine.metadata.models import SourceConfig


class BaseIngestor(ABC):
    """Abstract ingestion contract used by the orchestration layer."""

    @abstractmethod
    def read(self, spark: Any, source: SourceConfig):
        """Read the configured source into a Spark DataFrame."""

