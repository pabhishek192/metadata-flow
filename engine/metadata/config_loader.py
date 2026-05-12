"""YAML configuration loading and validation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from engine.exceptions import ConfigurationError
from engine.metadata.models import EnvironmentConfig, PipelineConfig


class ConfigLoader:
    """Loads pipeline and environment YAML files into typed metadata models."""

    def __init__(self, project_root: str | Path) -> None:
        self.project_root = Path(project_root).resolve()
        self.config_root = self.project_root / "configs"
        self.pipeline_root = self.config_root / "pipelines"
        self.environment_root = self.config_root / "environments"

    def load_pipeline_config(self, pipeline: str | Path) -> PipelineConfig:
        """Load a pipeline YAML by name, filename, or full path."""

        path = self._resolve_yaml_path(pipeline, self.pipeline_root)
        raw = self._read_yaml(path)
        self._require(raw, ["pipeline_name", "source", "target"])
        self._require(raw["source"], ["type"])
        self._require(raw["target"], ["table"])
        return PipelineConfig.from_dict(raw)

    def load_environment_config(self, environment: str | Path) -> EnvironmentConfig:
        """Load an environment YAML by name, filename, or full path."""

        path = self._resolve_yaml_path(environment, self.environment_root)
        raw = self._read_yaml(path)
        self._require(raw, ["environment"])
        return EnvironmentConfig.from_dict(raw)

    def _resolve_yaml_path(self, value: str | Path, root: Path) -> Path:
        candidate = Path(value)
        if candidate.is_file():
            return candidate.resolve()

        name = candidate.name
        if not name.endswith((".yml", ".yaml")):
            name = f"{name}.yml"

        path = root / name
        if not path.is_file():
            raise ConfigurationError(f"Configuration file not found: {path}")
        return path.resolve()

    def _read_yaml(self, path: Path) -> dict[str, Any]:
        try:
            with path.open("r", encoding="utf-8") as handle:
                loaded = yaml.safe_load(handle) or {}
        except yaml.YAMLError as exc:
            raise ConfigurationError(f"Invalid YAML in {path}: {exc}") from exc
        except OSError as exc:
            raise ConfigurationError(f"Unable to read {path}: {exc}") from exc

        if not isinstance(loaded, dict):
            raise ConfigurationError(f"YAML root must be a mapping: {path}")
        return loaded

    @staticmethod
    def _require(raw: dict[str, Any], fields: list[str]) -> None:
        missing = [field for field in fields if field not in raw or raw[field] is None]
        if missing:
            joined = ", ".join(missing)
            raise ConfigurationError(f"Missing required configuration fields: {joined}")

