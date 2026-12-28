"""Async token-bucket rate limiter and jittered exponential backoff utilities."""

from __future__ import annotations

import asyncio
import random
import time


class AsyncTokenBucket:
    """Thread-safe/coroutine-safe async token bucket using monotonic time."""

    def __init__(self, rate_per_sec: float, burst: int | None = None) -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be positive")
        self.rate_per_sec = float(rate_per_sec)
        self.capacity = float(burst if burst is not None else max(1, int(rate_per_sec)))
        self._tokens = self.capacity
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, tokens: float = 1.0) -> None:
        """Wait until `tokens` are available and deduct them."""
        if tokens > self.capacity:
            raise ValueError(f"Requested {tokens} tokens exceeds bucket capacity {self.capacity}")

        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self._last_refill)
                self._tokens = min(self.capacity, self._tokens + elapsed * self.rate_per_sec)
                self._last_refill = now
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return
                wait_s = (tokens - self._tokens) / self.rate_per_sec
            await asyncio.sleep(wait_s)


def compute_backoff(
    attempt: int,
    base_s: float = 0.25,
    max_s: float = 8.0,
    rng: random.Random | None = None,
) -> float:
    """Return full-jitter exponential backoff delay in seconds for 0-indexed `attempt`."""
    if base_s <= 0.0 or max_s <= 0.0:
        return 0.0
    ceiling = min(max_s, base_s * (2**attempt))
    generator = rng or random
    return float(generator.uniform(0.0, ceiling))
