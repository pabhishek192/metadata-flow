# Metadata-Driven Data Pipeline Framework

Enterprise-grade, YAML-driven ETL framework built with Python, PySpark, Delta Lake, and Databricks-compatible execution patterns. Pipeline behavior lives in metadata, so ingestion, transformations, validation, load strategy, retries, and audit behavior can be changed without editing orchestration code.

This framework intentionally does not implement a Bronze/Silver/Gold medallion architecture. It is a reusable execution engine for configurable source-to-target pipelines.

## Architecture

- `configs/pipelines`: Pipeline metadata for source, target, load type, keys, watermark, transformations, validation, retry, and audit settings.
- `configs/environments`: Runtime metadata for Spark, logging, audit tables, retry defaults, and validation behavior.
- `engine/metadata`: YAML loading and typed configuration models.
- `engine/ingestion`: Dynamic CSV, JSON, Parquet, and Delta readers.
- `engine/transformation`: Reusable config-driven transformations.
- `engine/validation`: Null, duplicate, row-count, and allowed-value checks.
- `engine/audit`: Delta-backed pipeline audit table with execution status tracking.
- `engine/retry`: Retry executor and decorator for transient failures.
- `engine/orchestration`: Pipeline runner and Databricks notebook orchestration adapter.
- `engine/utils`: Spark session, Delta merge/write helpers, watermark helpers, and exception utilities.

## Setup

```bash
cd data-pipeline-framework
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

On Databricks, attach the repo to a cluster with the Delta runtime available. The same source code can be imported from a Repo path or packaged into a wheel for Jobs.

## Local Execution

```bash
python run_pipeline.py --pipeline customer --environment dev
python run_pipeline.py --pipeline sales --environment dev
```

For local Spark runs, update source paths and target catalog settings in YAML to paths/tables your local Spark metastore can access.

## Databricks Execution

Use `notebooks/shared/run_pipeline_notebook.py` as a Databricks notebook. Set widgets:

- `project_root`: Repo path containing this project.
- `pipeline`: `customer`, `sales`, or another YAML config name.
- `environment`: `prod`, `dev`, or another environment YAML name.

Example job parameters:

```text
project_root=/Workspace/Repos/data/platform/data-pipeline-framework
pipeline=customer
environment=prod
```

## Pipeline YAML

```yaml
pipeline_name: customer_pipeline

source:
  type: csv
  path: /mnt/raw/customer/

target:
  catalog: demo
  schema: analytics
  table: customer

load_type: incremental

primary_key:
  - customer_id

watermark_column: updated_at

validation:
  null_check:
    - customer_id
```

Supported source types:

- `csv`
- `json`
- `parquet`
- `delta`

Supported transformation types:

- `select_columns`
- `rename_columns`
- `cast_columns`
- `derive_columns`
- `filter`
- `drop_columns`
- `drop_duplicates`
- `add_ingestion_metadata`
- `select_expr`

## Incremental Loading

For `load_type: incremental`, the runner reads the last successful `watermark_value` from the audit table and filters the source with:

```text
source.watermark_column > last_successful_watermark
```

The framework then writes the target using Delta merge/upsert when primary keys are configured.

## Delta Merge

The reusable merge logic lives in `engine/utils/delta_writer.py` and builds a primary-key merge condition:

```text
target.`customer_id` = source.`customer_id`
```

It performs:

- `whenMatchedUpdateAll`
- `whenNotMatchedInsertAll`

If the target table does not exist, the first run creates it as a Delta table.

## Audit Logging

Audit records are written to the configured Delta table. Captured fields:

- `pipeline_name`
- `execution_id`
- `start_time`
- `end_time`
- `status`
- `row_count`
- `error_message`
- `execution_duration_seconds`
- `watermark_value`

The framework writes a `RUNNING` record at start and a final `SUCCESS` or `FAILED` record at completion.

## Logging

Logs are written to console and file using Python's standard `logging` module. Default file:

```text
logs/pipeline-framework.log
```

Each log line includes pipeline name and execution ID.

## Tests

```bash
pytest
```

The included unit tests focus on metadata loading and retry behavior so they can run without a Spark cluster. Add Spark integration tests in CI with a Databricks job cluster or a local Delta-enabled Spark runtime.

## Extensibility

The framework is ready for:

- Apache Airflow operators calling `PipelineRunner`.
- Microsoft Fabric notebooks using the same metadata contracts.
- REST API execution wrappers.
- Streamlit monitoring dashboard over the audit table.
- Great Expectations validation adapters.
- CI/CD packaging as a wheel.
- Cloud-agnostic deployment using environment YAML.

