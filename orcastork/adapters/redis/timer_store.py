"""Redis ``TimerStore`` — one global due index plus a hash of timers per session.

``timers_due`` is a sorted set of ``session_id|key`` members scored by the time, in epoch milliseconds,
each next becomes claimable: its due time, moved past a claim's TTL once claimed, so a session id cannot
contain ``|``. ``timers:{session}`` maps each key to ``<due ms>|<timer JSON>``; the prefix lets ``remove``
tell a re-armed timer from the claimed one without decoding it. The DataPoint inside travels in the
inbox's wire form. The hash lives at least one state TTL past its latest due time, and at least as long as
the session's TTL floor, which arming through the manager or a context raises to the timer's grace past it.
The due index never expires, and a member whose hash entry is gone is dropped when it is next claimed.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import orjson
from loguru import logger
from redis.asyncio import Redis

from ...clock import Clock, SystemClock
from ...datapoints import parse_data_point
from ...exceptions import InvalidTimerError, StaleEpochError, UnknownDataPointTypeError
from ...ids import Epoch, NamespaceId, SessionId
from ...ports.timer_store import DueTimer
from .inbox import encode_data_point
from .store import epoch_key
from .ttl import DEFAULT_STATE_TTL_MS, slide_ttl, ttl_floor_key

_DUE_INDEX = 'timers_due'
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Fenced exactly like the store's guarded writes; an empty epoch is the host's unfenced arm. The hash keeps
# the longest expiry any arm asked for, and never less than the session's TTL floor. KEYS = epoch, hash, due
# index, TTL floor; ARGV = epoch ('' unfenced), key, member, due ms, value, hash TTL ms.
_ARM_SCRIPT = """
if ARGV[1] ~= '' then
  local epoch = tonumber(ARGV[1])
  local stored = tonumber(redis.call('GET', KEYS[1]) or '0')
  if epoch < stored then return -1 end
  if epoch > stored then redis.call('SET', KEYS[1], epoch) end
end
redis.call('HSET', KEYS[2], ARGV[2], ARGV[5])
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[3])
local ttl = math.max(tonumber(ARGV[6]), redis.call('PTTL', KEYS[4]))
redis.call('PEXPIRE', KEYS[2], ttl, 'NX')
redis.call('PEXPIRE', KEYS[2], ttl, 'GT')
return 0
"""

# KEYS = epoch, hash, due index; ARGV = epoch ('' unfenced), key, member.
_CANCEL_SCRIPT = """
if ARGV[1] ~= '' then
  local epoch = tonumber(ARGV[1])
  local stored = tonumber(redis.call('GET', KEYS[1]) or '0')
  if epoch < stored then return -1 end
  if epoch > stored then redis.call('SET', KEYS[1], epoch) end
end
redis.call('HDEL', KEYS[2], ARGV[2])
redis.call('ZREM', KEYS[3], ARGV[3])
return 0
"""

# Claims by re-scoring past the claim's TTL, so other pods skip the member and a dead claimer's members
# come back. Returns member, value pairs. Each hash is named from its member, so it is not in KEYS.
# KEYS = due index; ARGV = now ms, limit, claimed-until ms.
_CLAIM_DUE_SCRIPT = """
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
local claimed = {}
for _, member in ipairs(members) do
  local separator = string.find(member, '|', 1, true)
  local session_hash = 'timers:' .. string.sub(member, 1, separator - 1)
  local value = redis.call('HGET', session_hash, string.sub(member, separator + 1))
  if value == false then
    redis.call('ZREM', KEYS[1], member)
  else
    redis.call('ZADD', KEYS[1], ARGV[3], member)
    table.insert(claimed, member)
    table.insert(claimed, value)
  end
end
return claimed
"""

# Removes the claimed timer only while its due time still matches; a re-armed one goes back to its due time.
# KEYS = hash, due index; ARGV = key, member, claimed due ms.
_REMOVE_SCRIPT = """
local value = redis.call('HGET', KEYS[1], ARGV[1])
if value == false then
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 0
end
local due = string.match(value, '^(%d+)|')
if due == ARGV[3] then
  redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 1
end
redis.call('ZADD', KEYS[2], due, ARGV[2])
return 0
"""


def _to_ms(instant: datetime) -> int:
    return (instant - _UNIX_EPOCH) // timedelta(milliseconds=1)


class RedisTimerStore:
    def __init__(self, redis: Redis, *, state_ttl_ms: int = DEFAULT_STATE_TTL_MS, clock: Clock | None = None) -> None:
        self._redis: Any = redis  # see RedisDataPointStore: redis-py's sync/async union typing
        self._state_ttl_ms = state_ttl_ms
        self._clock = clock or SystemClock()

    @staticmethod
    def _hash(session_id: SessionId) -> str:
        return f'timers:{session_id}'

    @staticmethod
    def _member(session_id: SessionId, key: str) -> str:
        return f'{session_id}|{key}'

    async def arm(self, timer: DueTimer, *, epoch: Epoch | None) -> None:
        if '|' in timer.session_id:
            raise InvalidTimerError(f'session id {timer.session_id!r} contains the member separator "|"')
        due_ms = _to_ms(timer.due_at)
        body = orjson.dumps(
            {'namespace_id': timer.namespace_id, 'data_point': encode_data_point(timer.data_point)}
        ).decode()
        hash_ttl_ms = max(due_ms - _to_ms(self._clock.now()), 0) + self._state_ttl_ms
        result = await self._redis.eval(
            _ARM_SCRIPT,
            4,
            epoch_key(timer.session_id),
            self._hash(timer.session_id),
            _DUE_INDEX,
            ttl_floor_key(timer.session_id),
            '' if epoch is None else str(int(epoch)),
            timer.key,
            self._member(timer.session_id, timer.key),
            str(due_ms),
            f'{due_ms}|{body}',
            str(hash_ttl_ms),
        )
        if int(result) == -1:
            raise StaleEpochError(f'epoch {epoch} is stale for session {timer.session_id}')
        # The script's SET of a newer epoch drops the key's expiry.
        await slide_ttl(self._redis, self._state_ttl_ms, timer.session_id, epoch_key(timer.session_id))

    async def cancel(self, session_id: SessionId, key: str, *, epoch: Epoch | None) -> None:
        result = await self._redis.eval(
            _CANCEL_SCRIPT,
            3,
            epoch_key(session_id),
            self._hash(session_id),
            _DUE_INDEX,
            '' if epoch is None else str(int(epoch)),
            key,
            self._member(session_id, key),
        )
        if int(result) == -1:
            raise StaleEpochError(f'epoch {epoch} is stale for session {session_id}')
        await slide_ttl(self._redis, self._state_ttl_ms, session_id, epoch_key(session_id))

    async def claim_due(self, now: datetime, limit: int, claim_ttl: timedelta) -> list[DueTimer]:
        if limit <= 0:
            return []
        now_ms = _to_ms(now)
        claimed = await self._redis.eval(
            _CLAIM_DUE_SCRIPT,
            1,
            _DUE_INDEX,
            str(now_ms),
            str(limit),
            str(now_ms + claim_ttl // timedelta(milliseconds=1)),
        )
        timers: list[DueTimer] = []
        for member, value in zip(claimed[::2], claimed[1::2], strict=True):
            # Left claimed, an unreadable timer comes back after the claim's TTL, possibly to a pod that reads
            # it, and meanwhile does not hold up the timers claimed with it.
            try:
                timers.append(self._decode(member, value))
            except UnknownDataPointTypeError:
                logger.warning('Skipped a due timer of a DataPoint type this process does not know', timer=member)
            except Exception:
                logger.exception('Skipped a due timer that could not be decoded', timer=member)
        return timers

    @staticmethod
    def _decode(member: str, value: str) -> DueTimer:
        session_id, key = member.split('|', 1)
        due_ms, body = value.split('|', 1)
        decoded = orjson.loads(body)
        return DueTimer(
            session_id=SessionId(session_id),
            namespace_id=NamespaceId(decoded['namespace_id']),
            key=key,
            due_at=_UNIX_EPOCH + timedelta(milliseconds=int(due_ms)),
            data_point=parse_data_point(orjson.loads(decoded['data_point'])),
        )

    async def remove(self, timer: DueTimer) -> None:
        await self._redis.eval(
            _REMOVE_SCRIPT,
            2,
            self._hash(timer.session_id),
            _DUE_INDEX,
            timer.key,
            self._member(timer.session_id, timer.key),
            str(_to_ms(timer.due_at)),
        )
