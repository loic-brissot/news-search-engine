"""In-process token-bucket rate limiter for per-API-key and per-client-IP limits (TASK-50)."""

from __future__ import annotations

import hashlib
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass

DEFAULT_RATE_LIMIT_API_PER_MINUTE: float = 120.0
DEFAULT_RATE_LIMIT_API_BURST: int = 30
DEFAULT_RATE_LIMIT_IP_PER_MINUTE: float = 120.0
DEFAULT_RATE_LIMIT_IP_BURST: int = 30
DEFAULT_RATE_LIMIT_MAX_BUCKETS: int = 10_000


def hash_api_key_bucket_id(token: str) -> str:
    """Return a non-secret, fixed-length bucket identifier for a Bearer API key."""
    digest = hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]
    return f"apikey:{digest}"


@dataclass(slots=True)
class _TokenBucket:
    tokens: float
    last_refill: float


class TokenBucketRateLimiter:
    """Thread-safe, bounded in-process token-bucket rate limiter."""

    def __init__(
        self,
        *,
        rate_per_minute: float,
        burst: int,
        max_buckets: int = DEFAULT_RATE_LIMIT_MAX_BUCKETS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate_per_minute < 0.0:
            raise ValueError(f"rate_per_minute must be >= 0, got {rate_per_minute}")
        if burst < 1:
            raise ValueError(f"burst must be >= 1, got {burst}")
        if max_buckets < 1:
            raise ValueError(f"max_buckets must be >= 1, got {max_buckets}")

        self._rate_per_second = rate_per_minute / 60.0
        self._capacity = float(burst)
        self._max_buckets = max_buckets
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: OrderedDict[str, _TokenBucket] = OrderedDict()

    @property
    def enabled(self) -> bool:
        return self._rate_per_second > 0.0

    def consume(self, bucket_key: str, *, cost: float = 1.0) -> tuple[bool, int]:
        """Attempt to consume `cost` tokens for `bucket_key`.

        Returns `(allowed, retry_after_seconds)`. When `allowed` is `False`,
        `retry_after_seconds` is a positive integer suitable for `Retry-After`.
        """
        if not self.enabled:
            return True, 0

        now = self._clock()
        with self._lock:
            bucket = self._buckets.get(bucket_key)
            if bucket is None:
                bucket = _TokenBucket(tokens=self._capacity, last_refill=now)
                self._buckets[bucket_key] = bucket
                if len(self._buckets) > self._max_buckets:
                    self._buckets.popitem(last=False)
            else:
                self._buckets.move_to_end(bucket_key)
                elapsed = max(0.0, now - bucket.last_refill)
                bucket.tokens = min(
                    self._capacity,
                    bucket.tokens + elapsed * self._rate_per_second,
                )
                bucket.last_refill = now

            if bucket.tokens >= cost:
                bucket.tokens -= cost
                return True, 0

            deficit = cost - bucket.tokens
            retry_after = max(1, math.ceil(deficit / self._rate_per_second))
            return False, retry_after

    def clear(self) -> None:
        """Remove all tracked token buckets."""
        with self._lock:
            self._buckets.clear()


__all__ = [
    "DEFAULT_RATE_LIMIT_API_BURST",
    "DEFAULT_RATE_LIMIT_API_PER_MINUTE",
    "DEFAULT_RATE_LIMIT_IP_BURST",
    "DEFAULT_RATE_LIMIT_IP_PER_MINUTE",
    "DEFAULT_RATE_LIMIT_MAX_BUCKETS",
    "TokenBucketRateLimiter",
    "hash_api_key_bucket_id",
]
