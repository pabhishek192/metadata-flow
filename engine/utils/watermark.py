"""Watermark helpers for incremental loads."""

from __future__ import annotations

from typing import Any


class WatermarkStrategy:
    """Applies watermark filters and extracts latest watermark values."""

    @staticmethod
    def apply(dataframe: Any, watermark_column: str | None, last_value: Any | None):
        if not watermark_column or last_value in (None, ""):
            return dataframe

        from pyspark.sql import functions as func

        return dataframe.filter(func.col(watermark_column) > func.lit(last_value))

    @staticmethod
    def max_value(dataframe: Any, watermark_column: str | None) -> Any | None:
        if not watermark_column:
            return None

        from pyspark.sql import functions as func

        rows = dataframe.agg(func.max(func.col(watermark_column)).alias("watermark")).collect()
        if not rows:
            return None
        return rows[0]["watermark"]

