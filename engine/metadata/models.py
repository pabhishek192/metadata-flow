"""Typed metadata models used by the pipeline framework."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def _list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value]
    return [str(value)]


@dataclass(frozen=True)
class RetryConfig:
    """Retry behavior for transient failures."""

    max_attempts: int = 1
    delay_seconds: float = 0
    backoff_multiplier: float = 1
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "RetryConfig":
        if not raw:
            return cls()
        return cls(
            max_attempts=int(raw.get("max_attempts", 1)),
            delay_seconds=float(raw.get("delay_seconds", 0)),
            backoff_multiplier=float(raw.get("backoff_multiplier", 1)),
        )

    def merge(self, override: dict[str, Any] | None) -> "RetryConfig":
        if not override:
            return self
        return RetryConfig(
            max_attempts=int(override.get("max_attempts", self.max_attempts)),
            delay_seconds=float(override.get("delay_seconds", self.delay_seconds)),
            backoff_multiplier=float(
                override.get("backoff_multiplier", self.backoff_multiplier)
            ),
            retry_on=self.retry_on,
        )


@dataclass(frozen=True)
class SourceConfig:
    """Source metadata for dynamic ingestion."""

    type: str
    path: str | None = None
    table: str | None = None
    options: dict[str, Any] = field(default_factory=dict)
    schema: Any | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SourceConfig":
        return cls(
            type=str(raw["type"]).lower(),
            path=raw.get("path"),
            table=raw.get("table"),
            options=dict(raw.get("options", {})),
            schema=raw.get("schema"),
        )


@dataclass(frozen=True)
class TargetConfig:
    """Target table metadata."""

    table: str
    catalog: str | None = None
    schema: str | None = None
    path: str | None = None
    mode: str | None = None
    options: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "TargetConfig":
        return cls(
            catalog=raw.get("catalog"),
            schema=raw.get("schema"),
            table=str(raw["table"]),
            path=raw.get("path"),
            mode=raw.get("mode"),
            options=dict(raw.get("options", {})),
        )

    @property
    def qualified_name(self) -> str:
        parts = [self.catalog, self.schema, self.table]
        return ".".join(part for part in parts if part)

    @property
    def quoted_name(self) -> str:
        parts = [self.catalog, self.schema, self.table]
        return ".".join(f"`{part}`" for part in parts if part)


@dataclass(frozen=True)
class PipelineConfig:
    """Metadata that fully describes a pipeline execution."""

    pipeline_name: str
    source: SourceConfig
    target: TargetConfig
    load_type: str = "full"
    primary_key: list[str] = field(default_factory=list)
    watermark_column: str | None = None
    validation: dict[str, Any] = field(default_factory=dict)
    transformations: list[dict[str, Any]] = field(default_factory=list)
    retry: dict[str, Any] = field(default_factory=dict)
    audit: dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    description: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PipelineConfig":
        return cls(
            pipeline_name=str(raw["pipeline_name"]),
            description=raw.get("description"),
            enabled=bool(raw.get("enabled", True)),
            source=SourceConfig.from_dict(raw["source"]),
            target=TargetConfig.from_dict(raw["target"]),
            load_type=str(raw.get("load_type", "full")).lower(),
            primary_key=_list(raw.get("primary_key")),
            watermark_column=raw.get("watermark_column"),
            validation=dict(raw.get("validation", {})),
            transformations=list(raw.get("transformations", [])),
            retry=dict(raw.get("retry", {})),
            audit=dict(raw.get("audit", {})),
        )


@dataclass(frozen=True)
class EnvironmentConfig:
    """Environment-level settings shared by pipeline runs."""

    environment: str
    spark: dict[str, Any] = field(default_factory=dict)
    paths: dict[str, Any] = field(default_factory=dict)
    audit: dict[str, Any] = field(default_factory=dict)
    retry: RetryConfig = field(default_factory=RetryConfig)
    runtime: dict[str, Any] = field(default_factory=dict)
    logging: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "EnvironmentConfig":
        return cls(
            environment=str(raw.get("environment", "dev")),
            spark=dict(raw.get("spark", {})),
            paths=dict(raw.get("paths", {})),
            audit=dict(raw.get("audit", {})),
            retry=RetryConfig.from_dict(raw.get("retry")),
            runtime=dict(raw.get("runtime", {})),
            logging=dict(raw.get("logging", {})),
            raw=dict(raw),
        )

    def resolve_path(self, project_root: Path, path_key: str, default: str) -> Path:
        configured = Path(str(self.paths.get(path_key, default)))
        return configured if configured.is_absolute() else project_root / configured

