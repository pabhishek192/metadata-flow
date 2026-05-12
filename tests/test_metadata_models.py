from __future__ import annotations

from engine.metadata.models import PipelineConfig, RetryConfig, TargetConfig


def test_retry_config_merge_prefers_override_values() -> None:
    base = RetryConfig(max_attempts=2, delay_seconds=1, backoff_multiplier=2)
    merged = base.merge({"max_attempts": 5})

    assert merged.max_attempts == 5
    assert merged.delay_seconds == 1
    assert merged.backoff_multiplier == 2


def test_target_config_builds_qualified_names() -> None:
    target = TargetConfig(catalog="demo", schema="analytics", table="customer")

    assert target.qualified_name == "demo.analytics.customer"
    assert target.quoted_name == "`demo`.`analytics`.`customer`"


def test_pipeline_config_accepts_single_primary_key() -> None:
    config = PipelineConfig.from_dict(
        {
            "pipeline_name": "example",
            "source": {"type": "parquet", "path": "/tmp/source"},
            "target": {"table": "target_table"},
            "primary_key": "id",
        }
    )

    assert config.primary_key == ["id"]

