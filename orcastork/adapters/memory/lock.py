"""In-memory ``SessionLock`` — a TTL lease (liveness) plus a monotonic epoch (correctness).

The epoch counter only ever increases, so every grant (including taking over an expired
lease) mints a strictly higher epoch. Liveness is decided against the injected clock, so
TTL expiry is deterministic in tests. The running index scores each entry by its lease expiry on the
clock's wall time, the time ``find_expired_running`` is asked about.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from ...clock import Clock
from ...exceptions import LockHeldError, StaleEpochError
from ...ids import Epoch, NamespaceId, SessionId
from ...ports.change_set import RunningSession

DEFAULT_TTL_SECONDS = 30.0


@dataclass
class _Lease:
    epoch: int
    expires_at: float


@dataclass
class _RunningEntry:
    namespace_id: NamespaceId
    epoch: int
    expires_at: datetime
    resume_count: int = 0


@dataclass
class _LockState:
    epoch_counter: int = 0
    lease: _Lease | None = None
    complete: bool = False


class InMemorySessionLock:
    def __init__(self, clock: Clock, *, ttl_seconds: float = DEFAULT_TTL_SECONDS) -> None:
        self._clock = clock
        self._ttl = ttl_seconds
        self._sessions: dict[SessionId, _LockState] = {}
        self._pass_expiries: dict[str, float] = {}
        self._running: dict[SessionId, _RunningEntry] = {}

    def _state(self, session_id: SessionId) -> _LockState:
        return self._sessions.setdefault(session_id, _LockState())

    def _is_live(self, state: _LockState) -> bool:
        return state.lease is not None and self._clock.monotonic() < state.lease.expires_at

    def _lease_expiry(self) -> datetime:
        return self._clock.now() + timedelta(seconds=self._ttl)

    def _unindex(self, session_id: SessionId, epoch: Epoch) -> None:
        entry = self._running.get(session_id)
        if entry is not None and entry.epoch == epoch:
            del self._running[session_id]

    async def acquire(self, session_id: SessionId, *, namespace_id: NamespaceId) -> Epoch:
        state = self._state(session_id)
        if self._is_live(state):
            raise LockHeldError(f'session {session_id} is already locked')
        state.epoch_counter += 1
        state.lease = _Lease(epoch=state.epoch_counter, expires_at=self._clock.monotonic() + self._ttl)
        previous = self._running.get(session_id)
        self._running[session_id] = _RunningEntry(
            namespace_id, state.epoch_counter, self._lease_expiry(), 0 if previous is None else previous.resume_count
        )
        return Epoch(state.epoch_counter)

    async def renew(self, session_id: SessionId, *, epoch: Epoch) -> None:
        state = self._state(session_id)
        if state.lease is None or state.lease.epoch != epoch or not self._is_live(state):
            raise StaleEpochError(f'epoch {epoch} does not hold the lock for session {session_id}')
        state.lease.expires_at = self._clock.monotonic() + self._ttl
        entry = self._running.get(session_id)
        if entry is not None:
            entry.expires_at = self._lease_expiry()

    async def release(
        self, session_id: SessionId, *, epoch: Epoch, unindex: bool = False, reset_resumes: bool = False
    ) -> None:
        state = self._state(session_id)
        if state.lease is not None and state.lease.epoch == epoch:
            state.lease = None
        if unindex:
            self._unindex(session_id, epoch)
        entry = self._running.get(session_id)
        if reset_resumes and entry is not None and entry.epoch == epoch:
            entry.resume_count = 0

    async def current_epoch(self, session_id: SessionId) -> Epoch:
        return Epoch(self._state(session_id).epoch_counter)

    async def is_held(self, session_id: SessionId) -> bool:
        return self._is_live(self._state(session_id))

    async def mark_complete(self, session_id: SessionId, *, epoch: Epoch) -> None:
        # The flag and the epoch counter live in one state object mutated under the single async
        # loop, so this compare-and-set is atomic: a writer below the current epoch (a fenced
        # predecessor superseded by a takeover) is rejected and cannot finalize the session.
        state = self._state(session_id)
        if int(epoch) < state.epoch_counter:
            raise StaleEpochError(f'epoch {epoch} is stale for session {session_id}')
        state.complete = True
        self._unindex(session_id, epoch)

    async def is_complete(self, session_id: SessionId) -> bool:
        return self._state(session_id).complete

    async def extend_ttl(self, session_id: SessionId, until: datetime) -> None:  # noqa: ARG002
        # Nothing in memory expires.
        return None

    async def clear_complete(self, session_id: SessionId) -> None:
        self._state(session_id).complete = False

    async def try_take_pass(self, name: str, ttl: timedelta) -> bool:
        now = self._clock.monotonic()
        if now < self._pass_expiries.get(name, now):
            return False
        self._pass_expiries[name] = now + ttl.total_seconds()
        return True

    async def find_expired_running(self, before: datetime, limit: int) -> list[RunningSession]:
        expired = sorted(
            ((session_id, entry) for session_id, entry in self._running.items() if entry.expires_at < before),
            key=lambda item: (item[1].expires_at, item[0]),
        )
        return [
            RunningSession(session_id, entry.namespace_id, Epoch(entry.epoch), entry.resume_count)
            for session_id, entry in expired[: max(limit, 0)]
        ]

    async def record_resume(self, session_id: SessionId, *, epoch: Epoch, resume_count: int) -> bool:
        entry = self._running.get(session_id)
        if entry is None or entry.epoch != epoch or entry.resume_count != resume_count:
            return False
        entry.resume_count += 1
        return True

    async def drop_running(self, session_id: SessionId, *, epoch: Epoch) -> None:
        self._unindex(session_id, epoch)
