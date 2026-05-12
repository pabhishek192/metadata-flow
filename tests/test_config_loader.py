from __future__ import annotations

from pathlib import Path

from engine.metadata.config_loader import ConfigLoader


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_load_customer_pipeline_config() -> None:
    config = ConfigLoader(PROJECT_ROOT).load_pipeline_config("customer")

    assert config.pipeline_name == "customer_pipeline"
    assert config.source.type == "csv"
    assert config.target.qualified_name == "demo.analytics.customer"
    assert config.load_type == "incremental"
    assert config.primary_key == ["customer_id"]
    assert config.watermark_column == "updated_at"


def test_load_dev_environment_config() -> None:
    config = ConfigLoader(PROJECT_ROOT).load_environment_config("dev")

    assert config.environment == "dev"
    assert config.retry.max_attempts == 3
    assert config.audit["enabled"] is True

