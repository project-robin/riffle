"""Per-provider token buckets and retry with exponential backoff.

The bucket shapes traffic inside one process. Global throughput across processes is capped
separately by the DBOS queue limiter (Postgres-backed), so the two together keep every
provider under its published limit.
"""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


class RateLimited(Exception):
    def __init__(self, retry_after: float | None = None, http_status: int = 429):
        super().__init__(f"rate limited (retry_after={retry_after})")
        self.retry_after = retry_after
        self.http_status = http_status


class TransientError(Exception):
    """Timeouts, 5xx, connection resets: worth retrying."""

    def __init__(self, msg: str, http_status: int | None = None):
        super().__init__(msg)
        self.http_status = http_status


class PermanentError(Exception):
    """Bad key, no credits, bad request: retrying will not help."""

    def __init__(self, msg: str, http_status: int | None = None):
        super().__init__(msg)
        self.http_status = http_status


class TokenBucket:
    def __init__(self, capacity: float, refill_per_sec: float, clock: Callable[[], float] = time.monotonic):
        self.capacity = capacity
        self.rate = refill_per_sec
        self.tokens = capacity
        self.clock = clock
        self.updated = clock()
        self.blocked_until = 0.0
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
        self.updated = now

    async def acquire(self, n: float = 1.0) -> float:
        """Wait for n tokens. Returns seconds spent waiting. FIFO: waiters queue on the lock."""
        waited = 0.0
        async with self._lock:
            while True:
                now = self.clock()
                if now < self.blocked_until:
                    delay = self.blocked_until - now
                else:
                    self._refill()
                    if self.tokens >= n:
                        self.tokens -= n
                        return waited
                    delay = (n - self.tokens) / self.rate
                await asyncio.sleep(delay)
                waited += delay

    def penalize(self, seconds: float) -> None:
        """Provider said slow down (429 / Retry-After): stop everyone, not just this caller."""
        self.blocked_until = max(self.blocked_until, self.clock() + seconds)
        self.tokens = 0.0


def backoff_delay(attempt: int, base: float, cap: float = 30.0) -> float:
    """Full-jitter exponential backoff (attempt starts at 1)."""
    return random.uniform(0, min(cap, base * 2 ** (attempt - 1)))


async def call_with_retry(
    fn: Callable[[int], Awaitable[T]],
    bucket: TokenBucket | None,
    attempts: int = 3,
    base: float = 0.5,
) -> tuple[T, int]:
    """Run fn(attempt) under the bucket, retrying RateLimited/TransientError. Returns (result, attempts_used)."""
    for attempt in range(1, attempts + 1):
        if bucket:
            await bucket.acquire()
        try:
            return await fn(attempt), attempt
        except RateLimited as e:
            wait = e.retry_after if e.retry_after is not None else backoff_delay(attempt, base * 4)
            if bucket:
                bucket.penalize(wait)
            if attempt == attempts:
                raise
            if not bucket:
                await asyncio.sleep(wait)
        except TransientError:
            if attempt == attempts:
                raise
            await asyncio.sleep(backoff_delay(attempt, base))
    raise AssertionError("unreachable")
