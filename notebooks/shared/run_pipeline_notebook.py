# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata-driven pipeline runner
# MAGIC This notebook is a Databricks-compatible wrapper around `run_pipeline.py`.

# COMMAND ----------

dbutils.widgets.text("project_root", "/Workspace/Repos/<user>/<repo>/data-pipeline-framework")
dbutils.widgets.text("pipeline", "customer")
dbutils.widgets.text("environment", "prod")

project_root = dbutils.widgets.get("project_root")
pipeline = dbutils.widgets.get("pipeline")
environment = dbutils.widgets.get("environment")

# COMMAND ----------

import sys

if project_root not in sys.path:
    sys.path.append(project_root)

from engine.orchestration.pipeline_runner import PipelineRunner

result = PipelineRunner(project_root).run(
    pipeline=pipeline,
    environment=environment,
)

display(result)

# COMMAND ----------

audit_table = "demo.audit.pipeline_audit"
display(
    spark.sql(
        f"""
        SELECT *
        FROM {audit_table}
        WHERE pipeline_name = '{result.pipeline_name}'
        ORDER BY end_time DESC
        LIMIT 20
        """
    )
)

