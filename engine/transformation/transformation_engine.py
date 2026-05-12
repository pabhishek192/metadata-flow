"""Config-driven transformation engine."""

from __future__ import annotations

from typing import Any

from engine.exceptions import TransformationError


class TransformationEngine:
    """Applies reusable transformations declared in pipeline YAML."""

    def apply(self, dataframe: Any, transformations: list[dict[str, Any]], execution_id: str):
        result = dataframe

        for index, step in enumerate(transformations, start=1):
            if not isinstance(step, dict):
                raise TransformationError(
                    f"Transformation step {index} must be a mapping"
                )

            transform_type = str(step.get("type", "")).lower()
            try:
                result = self._apply_step(result, transform_type, step, execution_id)
            except Exception as exc:
                raise TransformationError(
                    f"Transformation step {index} ({transform_type}) failed: {exc}"
                ) from exc

        return result

    def _apply_step(
        self,
        dataframe: Any,
        transform_type: str,
        step: dict[str, Any],
        execution_id: str,
    ):
        from pyspark.sql import functions as func

        if transform_type == "select_columns":
            return dataframe.select(*list(step["columns"]))

        if transform_type == "rename_columns":
            result = dataframe
            for source_column, target_column in dict(step["columns"]).items():
                result = result.withColumnRenamed(source_column, target_column)
            return result

        if transform_type == "cast_columns":
            result = dataframe
            for column, data_type in dict(step["columns"]).items():
                result = result.withColumn(column, func.col(column).cast(str(data_type)))
            return result

        if transform_type == "derive_columns":
            result = dataframe
            for column, expression in dict(step["columns"]).items():
                result = result.withColumn(column, func.expr(str(expression)))
            return result

        if transform_type == "filter":
            return dataframe.filter(str(step["condition"]))

        if transform_type == "drop_columns":
            return dataframe.drop(*list(step["columns"]))

        if transform_type == "drop_duplicates":
            columns = list(step.get("columns", []))
            return dataframe.dropDuplicates(columns) if columns else dataframe.dropDuplicates()

        if transform_type == "add_ingestion_metadata":
            return (
                dataframe.withColumn("execution_id", func.lit(execution_id))
                .withColumn("ingestion_timestamp", func.current_timestamp())
            )

        if transform_type == "select_expr":
            return dataframe.selectExpr(*list(step["expressions"]))

        raise TransformationError(f"Unsupported transformation type: {transform_type}")

