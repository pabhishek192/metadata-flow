"""Audit table framework for pipeline execution tracking."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

from engine.exceptions import AuditError
from engine.metadata.models import EnvironmentConfig, PipelineConfig


@dataclass(frozen=True)
class AuditRecord:
    """Serializable pipeline audit record."""

    pipeline_name: str
    execution_id: str
    start_time: str
    end_time: str | None
    status: str
    row_count: int
    error_message: str | None
    execution_duration_seconds: float | None
    watermark_value: str | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AuditManager:
    """Persists pipeline start, success, and failure audit events."""

    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RUNNING = "RUNNING"

    def __init__(self, env_config: EnvironmentConfig) -> None:
        self.env_config = env_config

    def is_enabled(self, pipeline_config: PipelineConfig | None = None) -> bool:
        if pipeline_config and pipeline_config.audit.get("enabled") is False:
            return False
        return bool(self.env_config.audit.get("enabled", True))

    def write_record(
        self,
        spark: Any,
        record: AuditRecord,
        pipeline_config: PipelineConfig | None = None,
    ) -> None:
        if not self.is_enabled(pipeline_config):
            return

        try:
            self._ensure_namespace(spark)
            dataframe = spark.createDataFrame([record.to_dict()], schema=self._schema())
            (
                dataframe.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(self._qualified_table_name())
            )
        except Exception as exc:
            raise AuditError(f"Unable to write audit record: {exc}") from exc

    def get_last_successful_watermark(
        self,
        spark: Any,
        pipeline_config: PipelineConfig,
    ) -> Any | None:
        if not self.is_enabled(pipeline_config):
            return pipeline_config.audit.get("default_watermark")

        default_watermark = (
            pipeline_config.audit.get("default_watermark")
            or pipeline_config.audit.get("default_start")
            or self.env_config.audit.get("default_watermark")
        )

        try:
            if not self._table_exists(spark):
                return default_watermark

            query = f"""
                SELECT watermark_value
                FROM {self._quoted_table_name()}
                WHERE pipeline_name = '{self._escape_sql(pipeline_config.pipeline_name)}'
                  AND status = '{self.SUCCESS}'
                  AND watermark_value IS NOT NULL
                ORDER BY end_time DESC
                LIMIT 1
            """
            rows = spark.sql(query).collect()
            return rows[0]["watermark_value"] if rows else default_watermark
        except Exception:
            return default_watermark

    @staticmethod
    def build_record(
        pipeline_name: str,
        execution_id: str,
        start_time: datetime,
        status: str,
        row_count: int = 0,
        error_message: str | None = None,
        watermark_value: Any | None = None,
    ) -> AuditRecord:
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()
        watermark = None if watermark_value is None else str(watermark_value)
        return AuditRecord(
            pipeline_name=pipeline_name,
            execution_id=execution_id,
            start_time=start_time.isoformat(),
            end_time=end_time.isoformat(),
            status=status,
            row_count=row_count,
            error_message=error_message,
            execution_duration_seconds=duration,
            watermark_value=watermark,
        )

    @staticmethod
    def build_running_record(
        pipeline_name: str,
        execution_id: str,
        start_time: datetime,
    ) -> AuditRecord:
        return AuditRecord(
            pipeline_name=pipeline_name,
            execution_id=execution_id,
            start_time=start_time.isoformat(),
            end_time=None,
            status=AuditManager.RUNNING,
            row_count=0,
            error_message=None,
            execution_duration_seconds=None,
            watermark_value=None,
        )

    def _ensure_namespace(self, spark: Any) -> None:
        catalog = self.env_config.audit.get("catalog")
        schema = self.env_config.audit.get("schema", "audit")
        if catalog:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
        else:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS `{schema}`")

    def _table_exists(self, spark: Any) -> bool:
        try:
            return bool(spark.catalog.tableExists(self._qualified_table_name()))
        except Exception:
            try:
                spark.sql(f"DESCRIBE TABLE {self._quoted_table_name()}")
                return True
            except Exception:
                return False

    def _qualified_table_name(self) -> str:
        catalog = self.env_config.audit.get("catalog")
        schema = self.env_config.audit.get("schema", "audit")
        table = self.env_config.audit.get("table", "pipeline_audit")
        return ".".join(part for part in [catalog, schema, table] if part)

    def _quoted_table_name(self) -> str:
        catalog = self.env_config.audit.get("catalog")
        schema = self.env_config.audit.get("schema", "audit")
        table = self.env_config.audit.get("table", "pipeline_audit")
        return ".".join(f"`{part}`" for part in [catalog, schema, table] if part)

    @staticmethod
    def _schema():
        from pyspark.sql.types import (
            DoubleType,
            LongType,
            StringType,
            StructField,
            StructType,
        )

        return StructType(
            [
                StructField("pipeline_name", StringType(), False),
                StructField("execution_id", StringType(), False),
                StructField("start_time", StringType(), False),
                StructField("end_time", StringType(), True),
                StructField("status", StringType(), False),
                StructField("row_count", LongType(), False),
                StructField("error_message", StringType(), True),
                StructField("execution_duration_seconds", DoubleType(), True),
                StructField("watermark_value", StringType(), True),
            ]
        )

    @staticmethod
    def _escape_sql(value: str) -> str:
        return value.replace("'", "''")
