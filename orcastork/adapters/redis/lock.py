"""Redis ``SessionLock`` — a ``PX`` liveness lease whose value is a monotonic minted epoch.

The lock value is the minted epoch, so acquire/release/renew are compare-by-epoch (Lua) — a stale
holder cannot release or extend a successor's lease. The epoch counter (``mint:{session}``)
only ever increases and advances only when a lease is actually granted, so a non-zero epoch means
the session was started at some point; lease expiry is Redis's own TTL (deterministic under
fakeredis time control in tests).

The lease scripts keep the running index: ``running_sessions``, a sorted set scored by the lease's expiry
in Unix milliseconds on the server's clock, the clock the ``PX`` lease itself expires on, and
``running_session``, which maps each session to ``<epoch>|<resume count>|<namespace>``. Acquire enters the
session, keeping its resume count; renew moves its score; a parking release and the completion mark remove it,
and a cancelled run's release resets its count, each only when the stored epoch is theirs. Neither key expires:
an entry leaves on park or completion, or through ``drop_running`` once its session completed or its state
expired.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from redis.asyncio import Redis

from ...clock import Clock, SystemClock
from ...exceptions import LockHeldError, StaleEpochError
from ...ids import Epoch, NamespaceId, SessionId
from ...ports.change_set import RunningSession
from .ttl import DEFAULT_STATE_TTL_MS, extend_ttl_until, slide_ttl

DEFAULT_TTL_MS = 30_000

_RUNNING_INDEX = 'running_sessions'
_RUNNING_ENTRIES = 'running_session'

# The lease's expiry in Unix ms on the server's clock. Expects ARGV[1] = lease TTL ms.
_LEASE_EXPIRY = """
local function lease_expiry()
  local now = redis.call('TIME')
  return now[1] * 1000 + math.floor(now[2] / 1000) + tonumber(ARGV[1])
end
"""

# Removes the session's index entry iff its stored epoch is ``epoch``, so a superseded run never unindexes.
_UNINDEX = """
local function unindex(index, entries, session_id, epoch)
  local stored = redis.call('HGET', entries, session_id)
  if stored and string.match(stored, '^(%d+)|') == epoch then
    redis.call('ZREM', index, session_id)
    redis.call('HDEL', entries, session_id)
  end
end
"""

# KEYS = lock, mint, index, entries; ARGV = lease TTL ms, session_id, namespace_id. Minting and taking the lease
# must be one atomic step, not INCR-then-SET: between those two calls the mint reads as advanced while no lease is
# held, which is indistinguishable from a started session whose owner died — and a caller that treats a minted
# epoch as "already started" (the manager's resume guard) would act on a session mid-acquire. Indexing in the same
# step means a held lease is never missing from the index. Returns the minted epoch, or 0 when a live lease
# already holds the lock.
_ACQUIRE = (
    _LEASE_EXPIRY
    + """
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
local epoch = redis.call('INCR', KEYS[2])
redis.call('SET', KEYS[1], epoch, 'PX', ARGV[1])
local resumes = string.match(redis.call('HGET', KEYS[4], ARGV[2]) or '', '^%d+|(%d+)|') or '0'
redis.call('ZADD', KEYS[3], lease_expiry(), ARGV[2])
redis.call('HSET', KEYS[4], ARGV[2], epoch .. '|' .. resumes .. '|' .. ARGV[3])
return epoch
"""
)
# KEYS = lock, index; ARGV = lease TTL ms, epoch, session_id. XX: a dropped entry is not re-entered by a renewal.
_RENEW = (
    _LEASE_EXPIRY
    + """
if redis.call('GET', KEYS[1]) ~= ARGV[2] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], 'XX', lease_expiry(), ARGV[3])
return 1
"""
)
# KEYS = lock, index, entries; ARGV = epoch, session_id, '1' to unindex (a park), '1' to reset the resume count (a
# cancellation). A run whose lease already lapsed still does both: no successor acquired, or the stored epoch would
# be the successor's.
_RELEASE = (
    _UNINDEX
    + """
if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end
if ARGV[3] == '1' then
  unindex(KEYS[2], KEYS[3], ARGV[2], ARGV[1])
elseif ARGV[4] == '1' then
  local stored = redis.call('HGET', KEYS[3], ARGV[2])
  local epoch, namespace = string.match(stored or '', '^(%d+)|%d+|(.*)$')
  if epoch == ARGV[1] then redis.call('HSET', KEYS[3], ARGV[2], epoch .. '|0|' .. namespace) end
end
return 1
"""
)
# KEYS = mint, complete, index, entries; ARGV = epoch, session_id. Compare against the live epoch and set the
# completion flag in one atomic script — a writer below the current epoch (a fenced predecessor) loses.
_COMPLETE = (
    _UNINDEX
    + """
if tonumber(redis.call('GET', KEYS[1]) or '0') > tonumber(ARGV[1]) then return 0 end
redis.call('SET', KEYS[2], '1')
unindex(KEYS[3], KEYS[4], ARGV[2], ARGV[1])
return 1
"""
)
# KEYS = entries; ARGV = session_id, epoch, resume count. Counts only against the entry the caller read, so a sweep
# racing another, or reading an entry a newer run has since replaced, resumes nothing.
_RECORD_RESUME = """
local stored = redis.call('HGET', KEYS[1], ARGV[1])
if not stored then return 0 end
local epoch, resumes, namespace = string.match(stored, '^(%d+)|(%d+)|(.*)$')
if epoch ~= ARGV[2] or resumes ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], epoch .. '|' .. (tonumber(resumes) + 1) .. '|' .. namespace)
return 1
"""
# KEYS = index, entries; ARGV = session_id, epoch.
_DROP = (
    _UNINDEX
    + """
unindex(KEYS[1], KEYS[2], ARGV[1], ARGV[2])
return 1
"""
)


class RedisSessionLock:
    def __init__(
        self,
        redis: Redis,
        *,
        ttl_ms: int = DEFAULT_TTL_MS,
        state_ttl_ms: int = DEFAULT_STATE_TTL_MS,
        clock: Clock | None = None,
    ) -> None:
        self._redis: Any = redis  # see RedisDataPointStore: redis-py's sync/async union typing
        self._ttl_ms = ttl_ms
        # The lease (`lock` key) lives for ttl_ms; the mint/complete counters outlive it by state_ttl_ms
        # so fencing stays monotonic and completion stays readable well beyond any recovery window.
        self._state_ttl_ms = state_ttl_ms
        self._clock = clock or SystemClock()

    @staticmethod
    def _lock_key(session_id: SessionId) -> str:
        return f'lock:{session_id}'

    @staticmethod
    def _mint_key(session_id: SessionId) -> str:
        return f'mint:{session_id}'

    @staticmethod
    def _complete_key(session_id: SessionId) -> str:
        return f'complete:{session_id}'

    @staticmethod
    def _pass_key(name: str) -> str:
        return f'maintenance:{name}'

    async def acquire(self, session_id: SessionId, *, namespace_id: NamespaceId) -> Epoch:
        epoch = int(
            await self._redis.eval(
                _ACQUIRE,
                4,
                self._lock_key(session_id),
                self._mint_key(session_id),
                _RUNNING_INDEX,
                _RUNNING_ENTRIES,
                str(self._ttl_ms),
                session_id,
                namespace_id,
            )
        )
        if epoch == 0:
            raise LockHeldError(f'session {session_id} is already locked')
        await slide_ttl(self._redis, self._state_ttl_ms, session_id, self._mint_key(session_id))
        return Epoch(epoch)

    async def renew(self, session_id: SessionId, *, epoch: Epoch) -> None:
        extended = await self._redis.eval(
            _RENEW, 2, self._lock_key(session_id), _RUNNING_INDEX, str(self._ttl_ms), str(int(epoch)), session_id
        )
        if not extended:
            raise StaleEpochError(f'epoch {epoch} does not hold the lock for session {session_id}')

    async def release(
        self, session_id: SessionId, *, epoch: Epoch, unindex: bool = False, reset_resumes: bool = False
    ) -> None:
        await self._redis.eval(
            _RELEASE,
            3,
            self._lock_key(session_id),
            _RUNNING_INDEX,
            _RUNNING_ENTRIES,
            str(int(epoch)),
            session_id,
            '1' if unindex else '0',
            '1' if reset_resumes else '0',
        )

    async def current_epoch(self, session_id: SessionId) -> Epoch:
        return Epoch(int(await self._redis.get(self._mint_key(session_id)) or 0))

    async def is_held(self, session_id: SessionId) -> bool:
        return bool(await self._redis.exists(self._lock_key(session_id)))

    async def mark_complete(self, session_id: SessionId, *, epoch: Epoch) -> None:
        marked = await self._redis.eval(
            _COMPLETE,
            4,
            self._mint_key(session_id),
            self._complete_key(session_id),
            _RUNNING_INDEX,
            _RUNNING_ENTRIES,
            str(int(epoch)),
            session_id,
        )
        if not marked:
            raise StaleEpochError(f'epoch {epoch} is stale for session {session_id}')
        await slide_ttl(
            self._redis, self._state_ttl_ms, session_id, self._mint_key(session_id), self._complete_key(session_id)
        )

    async def is_complete(self, session_id: SessionId) -> bool:
        return bool(await self._redis.exists(self._complete_key(session_id)))

    async def extend_ttl(self, session_id: SessionId, until: datetime) -> None:
        await extend_ttl_until(
            self._redis, self._clock, until, session_id, self._mint_key(session_id), self._complete_key(session_id)
        )

    async def clear_complete(self, session_id: SessionId) -> None:
        await self._redis.delete(self._complete_key(session_id))

    async def try_take_pass(self, name: str, ttl: timedelta) -> bool:
        return bool(await self._redis.set(self._pass_key(name), '1', nx=True, px=ttl // timedelta(milliseconds=1)))

    async def find_expired_running(self, before: datetime, limit: int) -> list[RunningSession]:
        if limit <= 0:
            return []
        before_ms = (before - datetime.fromtimestamp(0, UTC)) // timedelta(milliseconds=1)
        session_ids = await self._redis.zrangebyscore(_RUNNING_INDEX, '-inf', f'({before_ms}', start=0, num=limit)
        if not session_ids:
            return []
        entries = await self._redis.hmget(_RUNNING_ENTRIES, session_ids)
        running = []
        # A member without an entry was unindexed after the range read; it is no longer running.
        for session_id, entry in zip(session_ids, entries, strict=True):
            if entry is not None:
                epoch, resume_count, namespace_id = entry.split('|', 2)
                running.append(
                    RunningSession(
                        SessionId(session_id), NamespaceId(namespace_id), Epoch(int(epoch)), int(resume_count)
                    )
                )
        return running

    async def record_resume(self, session_id: SessionId, *, epoch: Epoch, resume_count: int) -> bool:
        return bool(
            await self._redis.eval(_RECORD_RESUME, 1, _RUNNING_ENTRIES, session_id, str(int(epoch)), str(resume_count))
        )

    async def drop_running(self, session_id: SessionId, *, epoch: Epoch) -> None:
        await self._redis.eval(_DROP, 2, _RUNNING_INDEX, _RUNNING_ENTRIES, session_id, str(int(epoch)))
