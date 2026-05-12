"""Reusable Delta Lake write and merge utilities."""

from __future__ import annotations

from typing import Any

from engine.exceptions import ConfigurationError
from engine.metadata.models import TargetConfig


class DeltaWriter:
    """Handles Delta table writes, overwrite, append, and merge/upsert."""

    def write(
        self,
        dataframe: Any,
        target: TargetConfig,
        load_type: str,
        primary_key: list[str] | None = None,
    ) -> None:
        load_mode = (target.mode or load_type or "full").lower()

        if load_mode in {"incremental", "merge", "upsert"} and primary_key:
            self.merge(dataframe, target, primary_key)
            return

        mode = "append" if load_mode == "append" else "overwrite"
        self._save_table(dataframe, target, mode=mode)

    def merge(
        self,
        dataframe: Any,
        target: TargetConfig,
        primary_key: list[str],
    ) -> None:
        if not primary_key:
            raise ConfigurationError("Delta merge requires at least one primary key")

        from delta.tables import DeltaTable

        spark = dataframe.sparkSession
        self.ensure_namespace(spark, target)

        if not self.table_exists(spark, target):
            self._save_table(dataframe, target, mode="overwrite")
            return

        merge_condition = " AND ".join(
            f"target.`{column}` = source.`{column}`" for column in primary_key
        )

        delta_table = (
            DeltaTable.forPath(spark, target.path)
            if target.path
            else DeltaTable.forName(spark, target.qualified_name)
        )

        (
            delta_table.alias("target")
            .merge(dataframe.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def _save_table(self, dataframe: Any, target: TargetConfig, mode: str) -> None:
        spark = dataframe.sparkSession
        self.ensure_namespace(spark, target)

        writer = (
            dataframe.write.format("delta")
            .mode(mode)
            .option("mergeSchema", "true")
        )

        for key, value in target.options.items():
            writer = writer.option(key, str(value))

        if target.path:
            writer.save(target.path)
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {target.quoted_name} "
                f"USING DELTA LOCATION '{target.path}'"
            )
        else:
            writer.saveAsTable(target.qualified_name)

    @staticmethod
    def ensure_namespace(spark: Any, target: TargetConfig) -> None:
        if target.catalog and target.schema:
            spark.sql(
                f"CREATE SCHEMA IF NOT EXISTS `{target.catalog}`.`{target.schema}`"
            )
        elif target.schema:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS `{target.schema}`")

    @staticmethod
    def table_exists(spark: Any, target: TargetConfig) -> bool:
        try:
            return bool(spark.catalog.tableExists(target.qualified_name))
        except Exception:
            try:
                spark.sql(f"DESCRIBE TABLE {target.quoted_name}")
                return True
            except Exception:
                return False

