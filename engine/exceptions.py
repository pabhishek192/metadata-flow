"""Centralized framework exception hierarchy."""

from __future__ import annotations


class FrameworkException(Exception):
    """Base exception for all framework-level failures."""


class ConfigurationError(FrameworkException):
    """Raised when a YAML or environment configuration is invalid."""


class IngestionError(FrameworkException):
    """Raised when source ingestion fails."""


class TransformationError(FrameworkException):
    """Raised when a transformation cannot be applied."""


class ValidationError(FrameworkException):
    """Raised when configured data quality checks fail."""


class AuditError(FrameworkException):
    """Raised when audit persistence fails."""


class PipelineExecutionError(FrameworkException):
    """Raised when a pipeline run fails."""

