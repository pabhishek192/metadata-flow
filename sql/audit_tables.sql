CREATE SCHEMA IF NOT EXISTS demo.audit;

CREATE TABLE IF NOT EXISTS demo.audit.pipeline_audit (
  pipeline_name STRING NOT NULL,
  execution_id STRING NOT NULL,
  start_time STRING NOT NULL,
  end_time STRING,
  status STRING NOT NULL,
  row_count BIGINT NOT NULL,
  error_message STRING,
  execution_duration_seconds DOUBLE,
  watermark_value STRING
)
USING DELTA;

