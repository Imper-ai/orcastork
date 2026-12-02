"""Sliding-TTL helpers shared by the Redis adapters.

Every per-session key — the store hashes (``dp``/``added``/``upd``), the revision/epoch counters,
the inbox stream, the ``mint``/``complete`` lock counters — carries a long TTL that is refreshed on
each write. An active session therefore never expires, while a finished one is reclaimed, bounding
Redis growth. The TTL (24h by default) is far larger than the second-scale fencing and recovery
windows, so it never interferes with lease takeover, epoch monotonicity, or completion reads.

An armed timer raises the session's TTL floor, ``keep:{session}``, to past its due time. Every refresh keeps
each key at least as long as the floor and never shortens an expiry, so a key the session creates after the
arm, or one a ``SET`` stripped of its TTL, still outlives the timer.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from ...clock import Clock
from ...ids import SessionId

DEFAULT_STATE_TTL_MS = 86_400_000  # 24 hours

# KEYS = floor, then the keys to refresh; ARGV = TTL ms, '1' to raise the floor to it first.
_REFRESH_SCRIPT = """
local ttl = tonumber(ARGV[1])
local floor = redis.call('PTTL', KEYS[1])
if floor > ttl then
  ttl = floor
elseif ARGV[2] == '1' then
  redis.call('SET', KEYS[1], '1', 'PX', ttl)
end
for i = 2, #KEYS do
  redis.call('PEXPIRE', KEYS[i], ttl, 'NX')
  redis.call('PEXPIRE', KEYS[i], ttl, 'GT')
end
return ttl
"""


def ttl_floor_key(session_id: SessionId) -> str:
    """The key whose expiry is the least any of the session's keys may have."""
    return f'keep:{session_id}'


async def slide_ttl(redis: Any, ttl_ms: int, session_id: SessionId, *keys: str) -> None:
    """Keep each of the session's keys at least ``ttl_ms`` more, and at least as long as its floor."""
    await redis.eval(_REFRESH_SCRIPT, 1 + len(keys), ttl_floor_key(session_id), *keys, str(ttl_ms), '0')


async def extend_ttl_until(redis: Any, clock: Clock, until: datetime, session_id: SessionId, *keys: str) -> None:
    """Raise the session's floor to ``until`` on ``clock``, and keep each key until then.

    Redis expires keys on its own clock, so the instant travels as the time left until it.
    """
    ttl_ms = (until - clock.now()) // timedelta(milliseconds=1)
    if ttl_ms > 0:
        await redis.eval(_REFRESH_SCRIPT, 1 + len(keys), ttl_floor_key(session_id), *keys, str(ttl_ms), '1')
