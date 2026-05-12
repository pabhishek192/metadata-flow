"""Spark session management for local and Databricks-compatible execution."""

from __future__ import annotations

from engine.metadata.models import EnvironmentConfig


class SparkSessionManager:
    """Creates Spark sessions with Delta Lake support."""

    @staticmethod
    def get_or_create(env_config: EnvironmentConfig):
        from pyspark.sql import SparkSession

        spark_options = env_config.spark
        app_name = str(spark_options.get("app_name", "metadata-driven-pipeline"))

        builder = SparkSession.builder.appName(app_name)

        master = spark_options.get("master")
        if master:
            builder = builder.master(str(master))

        config = {
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            **dict(spark_options.get("config", {})),
        }

        for key, value in config.items():
            builder = builder.config(key, str(value))

        try:
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
        except ImportError:
            pass

        if bool(spark_options.get("enable_hive_support", False)):
            builder = builder.enableHiveSupport()

        return builder.getOrCreate()
