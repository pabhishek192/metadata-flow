"""Pipeline orchestration entrypoint."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from engine.audit.audit_manager import AuditManager
from engine.exceptions import PipelineExecutionError
from engine.ingestion.ingestion_factory import IngestionFactory
from engine.logging.logger_factory import LoggerFactory
from engine.metadata.config_loader import ConfigLoader
from engine.metadata.models import EnvironmentConfig, PipelineConfig
from engine.retry.retry_policy import RetryExecutor
from engine.transformation.transformation_engine import TransformationEngine
from engine.utils.delta_writer import DeltaWriter
from engine.utils.spark_session import SparkSessionManager
from engine.utils.watermark import WatermarkStrategy
from engine.validation.validation_engine import ValidationEngine


@dataclass(frozen=True)
class PipelineRunResult:
    """Runtime summary returned by the runner."""

    pipeline_name: str
    execution_id: str
    status: str
    row_count: int
    watermark_value: Any | None


class PipelineRunner:
    """Coordinates metadata loading, ingestion, transformation, validation, and writes."""

    def __init__(self, project_root: str | Path) -> None:
        self.project_root = Path(project_root).resolve()
        self.config_loader = ConfigLoader(self.project_root)
        self.transformation_engine = TransformationEngine()
        self.validation_engine = ValidationEngine()
        self.delta_writer = DeltaWriter()

    def run(self, pipeline: str, environment: str = "dev") -> PipelineRunResult:
        env_config = self.config_loader.load_environment_config(environment)
        pipeline_config = self.config_loader.load_pipeline_config(pipeline)
        execution_id = str(uuid4())
        start_time = datetime.now(timezone.utc)

        log_dir = env_config.resolve_path(self.project_root, "log_dir", "logs")
        log_level = str(env_config.logging.get("level", "INFO"))
        LoggerFactory.configure(log_dir=log_dir, level=log_level)
        logger = LoggerFactory.get_logger(
            "orchestration.pipeline_runner",
            pipeline_config.pipeline_name,
            execution_id,
        )

        logger.info("Pipeline run started")
        if not pipeline_config.enabled:
            logger.info("Pipeline is disabled in metadata; skipping execution")
            return PipelineRunResult(
                pipeline_name=pipeline_config.pipeline_name,
                execution_id=execution_id,
                status="SKIPPED",
                row_count=0,
                watermark_value=None,
            )

        spark = SparkSessionManager.get_or_create(env_config)
        audit_manager = AuditManager(env_config)
        retry_policy = env_config.retry.merge(pipeline_config.retry)
        retry_executor = RetryExecutor(policy=retry_policy, logger=logger)

        running_record = AuditManager.build_running_record(
            pipeline_config.pipeline_name,
            execution_id,
            start_time,
        )
        audit_manager.write_record(spark, running_record, pipeline_config)

        try:
            result = retry_executor.execute(
                self._execute_pipeline,
                spark,
                env_config,
                pipeline_config,
                execution_id,
                audit_manager,
                logger,
            )
            success_record = AuditManager.build_record(
                pipeline_name=pipeline_config.pipeline_name,
                execution_id=execution_id,
                start_time=start_time,
                status=AuditManager.SUCCESS,
                row_count=result.row_count,
                watermark_value=result.watermark_value,
            )
            audit_manager.write_record(spark, success_record, pipeline_config)
            logger.info(
                "Pipeline run completed successfully with %s row(s)",
                result.row_count,
            )
            return result
        except Exception as exc:
            failure_record = AuditManager.build_record(
                pipeline_name=pipeline_config.pipeline_name,
                execution_id=execution_id,
                start_time=start_time,
                status=AuditManager.FAILED,
                error_message=str(exc),
            )
            audit_manager.write_record(spark, failure_record, pipeline_config)
            logger.exception("Pipeline run failed")
            raise PipelineExecutionError(
                f"Pipeline '{pipeline_config.pipeline_name}' failed: {exc}"
            ) from exc

    def _execute_pipeline(
        self,
        spark: Any,
        env_config: EnvironmentConfig,
        pipeline_config: PipelineConfig,
        execution_id: str,
        audit_manager: AuditManager,
        logger: Any,
    ) -> PipelineRunResult:
        ingestor = IngestionFactory.create(pipeline_config.source.type)

        logger.info("Reading source type '%s'", pipeline_config.source.type)
        dataframe = ingestor.read(spark, pipeline_config.source)

        if pipeline_config.load_type == "incremental":
            last_watermark = audit_manager.get_last_successful_watermark(
                spark,
                pipeline_config,
            )
            logger.info("Applying watermark filter from value: %s", last_watermark)
            dataframe = WatermarkStrategy.apply(
                dataframe,
                pipeline_config.watermark_column,
                last_watermark,
            )

        logger.info("Applying configured transformations")
        dataframe = self.transformation_engine.apply(
            dataframe,
            pipeline_config.transformations,
            execution_id,
        )

        fail_fast = bool(env_config.runtime.get("fail_fast_validation", True))
        logger.info("Running configured validations")
        validation_result = self.validation_engine.validate(
            dataframe,
            pipeline_config.validation,
            fail_fast=fail_fast,
        )
        if not validation_result.passed:
            logger.warning("Validation completed with errors: %s", validation_result.errors)

        row_count = dataframe.count()
        watermark_value = WatermarkStrategy.max_value(
            dataframe,
            pipeline_config.watermark_column,
        )

        logger.info("Writing %s row(s) to target %s", row_count, pipeline_config.target.qualified_name)
        self.delta_writer.write(
            dataframe=dataframe,
            target=pipeline_config.target,
            load_type=pipeline_config.load_type,
            primary_key=pipeline_config.primary_key,
        )

        return PipelineRunResult(
            pipeline_name=pipeline_config.pipeline_name,
            execution_id=execution_id,
            status=AuditManager.SUCCESS,
            row_count=row_count,
            watermark_value=watermark_value,
        )

