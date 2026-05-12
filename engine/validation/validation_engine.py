"""Config-driven validation framework."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from engine.exceptions import ValidationError


@dataclass(frozen=True)
class ValidationResult:
    """Result of configured data quality checks."""

    passed: bool
    errors: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)


class ValidationEngine:
    """Runs reusable validation checks declared in pipeline YAML."""

    def validate(
        self,
        dataframe: Any,
        validation_config: dict[str, Any],
        fail_fast: bool = True,
    ) -> ValidationResult:
        errors: list[str] = []
        metrics: dict[str, Any] = {}

        null_columns = list(validation_config.get("null_check", []))
        for column in null_columns:
            count = dataframe.filter(dataframe[column].isNull()).count()
            metrics[f"null_count_{column}"] = count
            if count > 0:
                errors.append(f"Column '{column}' contains {count} null value(s)")

        duplicate_columns = list(validation_config.get("duplicate_check", []))
        if duplicate_columns:
            duplicate_count = (
                dataframe.groupBy(*duplicate_columns)
                .count()
                .filter("count > 1")
                .count()
            )
            metrics["duplicate_key_count"] = duplicate_count
            if duplicate_count > 0:
                joined = ", ".join(duplicate_columns)
                errors.append(
                    f"Duplicate key combination(s) found for column(s): {joined}"
                )

        min_rows = validation_config.get("min_row_count")
        if min_rows is not None:
            row_count = dataframe.count()
            metrics["row_count"] = row_count
            if row_count < int(min_rows):
                errors.append(
                    f"Row count {row_count} is less than configured minimum {min_rows}"
                )

        allowed_values = dict(validation_config.get("allowed_values", {}))
        for column, values in allowed_values.items():
            invalid_count = ~dataframe[column].isin(list(values))
            count = dataframe.filter(invalid_count).count()
            metrics[f"invalid_allowed_values_{column}"] = count
            if count > 0:
                errors.append(f"Column '{column}' has {count} disallowed value(s)")

        result = ValidationResult(passed=not errors, errors=errors, metrics=metrics)
        if fail_fast and errors:
            raise ValidationError("; ".join(errors))
        return result

