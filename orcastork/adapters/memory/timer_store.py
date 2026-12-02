"""In-memory ``TimerStore`` — the armed timers plus the time each next becomes claimable.

Fenced against the in-memory store's epoch record, so a timer arm is refused exactly when a store write
at that epoch would be.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from ...ids import Epoch, SessionId
from ...ports.timer_store import DueTimer
from .store import InMemoryDataPointStore


class InMemoryTimerStore:
    def __init__(self, store: InMemoryDataPointStore | None = None) -> None:
        self._fence = store or InMemoryDataPointStore()
        self._timers: dict[tuple[SessionId, str], DueTimer] = {}
        # Starts at the due time, and moves past a claim's TTL when claimed.
        self._claimable_at: dict[tuple[SessionId, str], datetime] = {}

    async def arm(self, timer: DueTimer, *, epoch: Epoch | None) -> None:
        if epoch is not None:
            self._fence.fence(timer.session_id, epoch)
        slot = (timer.session_id, timer.key)
        self._timers[slot] = timer
        self._claimable_at[slot] = timer.due_at

    async def cancel(self, session_id: SessionId, key: str, *, epoch: Epoch | None) -> None:
        if epoch is not None:
            self._fence.fence(session_id, epoch)
        self._timers.pop((session_id, key), None)
        self._claimable_at.pop((session_id, key), None)

    async def claim_due(self, now: datetime, limit: int, claim_ttl: timedelta) -> list[DueTimer]:
        due = sorted((at, slot) for slot, at in self._claimable_at.items() if at <= now)[: max(limit, 0)]
        for _, slot in due:
            self._claimable_at[slot] = now + claim_ttl
        return [self._timers[slot] for _, slot in due]

    async def remove(self, timer: DueTimer) -> None:
        slot = (timer.session_id, timer.key)
        stored = self._timers.get(slot)
        if stored is None:
            return
        if stored.due_at == timer.due_at:
            del self._timers[slot]
            del self._claimable_at[slot]
        else:
            self._claimable_at[slot] = stored.due_at
