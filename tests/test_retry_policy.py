from __future__ import annotations

import pytest

from engine.metadata.models import RetryConfig
from engine.retry.retry_policy import RetryExecutor


def test_retry_executor_retries_until_success() -> None:
    attempts = {"count": 0}
    policy = RetryConfig(max_attempts=3, delay_seconds=0, backoff_multiplier=1)

    def flaky_operation() -> str:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("temporary")
        return "ok"

    assert RetryExecutor(policy).execute(flaky_operation) == "ok"
    assert attempts["count"] == 3


def test_retry_executor_raises_after_max_attempts() -> None:
    policy = RetryConfig(max_attempts=2, delay_seconds=0, backoff_multiplier=1)

    with pytest.raises(RuntimeError):
        RetryExecutor(policy).execute(lambda: (_ for _ in ()).throw(RuntimeError("x")))

