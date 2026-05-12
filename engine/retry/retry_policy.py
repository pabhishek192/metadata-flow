"""Retry utilities for transient pipeline operations."""

from __future__ import annotations

import functools
import logging
import time
from collections.abc import Callable
from typing import ParamSpec, TypeVar

from engine.metadata.models import RetryConfig

P = ParamSpec("P")
T = TypeVar("T")


class RetryExecutor:
    """Executes callables according to a configurable retry policy."""

    def __init__(
        self,
        policy: RetryConfig,
        logger: logging.LoggerAdapter | None = None,
    ) -> None:
        self.policy = policy
        self.logger = logger

    def execute(self, func: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
        attempt = 1
        delay = self.policy.delay_seconds

        while True:
            try:
                return func(*args, **kwargs)
            except self.policy.retry_on as exc:
                if attempt >= self.policy.max_attempts:
                    if self.logger:
                        self.logger.exception(
                            "Retry attempts exhausted after %s attempt(s)",
                            attempt,
                        )
                    raise

                if self.logger:
                    self.logger.warning(
                        "Attempt %s failed with %s. Retrying in %.2f seconds.",
                        attempt,
                        exc.__class__.__name__,
                        delay,
                    )

                if delay > 0:
                    time.sleep(delay)
                delay *= self.policy.backoff_multiplier
                attempt += 1


def retryable(
    policy: RetryConfig,
    logger: logging.LoggerAdapter | None = None,
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    """Decorator form of RetryExecutor for reusable operations."""

    def decorator(func: Callable[P, T]) -> Callable[P, T]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            return RetryExecutor(policy, logger).execute(func, *args, **kwargs)

        return wrapper

    return decorator

