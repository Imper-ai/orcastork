"""Sliding-TTL helpers shared by the Redis adapters.

Every per-session key — the store hashes (``dp``/``added``/``upd``), the revision/epoch counters,
the inbox stream, the ``mint``/``complete`` lock counters — carries a long TTL that is refreshed on
each write. An active session therefore never expires, while a finished one is reclaimed, bounding
Redis growth. The TTL (24h by default) is far larger than the second-scale fencing and recovery
windows, so it never interferes with lease takeover, epoch monotonicity, or completion reads.

A refresh never shortens an expiry: an armed timer extends the session's keys past its due time, and
the session's own writes in the meantime must not pull them back in.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from ...clock import Clock

DEFAULT_STATE_TTL_MS = 86_400_000  # 24 hours


async def slide_ttl(redis: Any, ttl_ms: int, *keys: str) -> None:
    """Keep each key at least ``ttl_ms`` more, in one round-trip (a missing key is left missing)."""
    async with redis.pipeline(transaction=False) as pipe:
        for key in keys:
            pipe.pexpire(key, ttl_ms, nx=True)
            pipe.pexpire(key, ttl_ms, gt=True)
        await pipe.execute()


async def extend_ttl_until(redis: Any, clock: Clock, until: datetime, *keys: str) -> None:
    """Keep each key until at least ``until`` on ``clock``.

    Redis expires keys on its own clock, so the instant travels as the time left until it.
    """
    ttl_ms = (until - clock.now()) // timedelta(milliseconds=1)
    if ttl_ms > 0:
        await slide_ttl(redis, ttl_ms, *keys)
