"""``SessionTimers`` — arms and cancels one session's durable timers.

Bound to a session, its namespace and an epoch: an operator's context binds the run's epoch, so a fenced
predecessor's arm is refused; the manager binds none, since a host arming a timer owns no run. Arming first
keeps the session's state, inbox and epoch counter until the timer's due time plus a grace, so the timer
never fires on a session whose keys expired under it.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from ..datapoints import BaseDataPoint
from ..ids import Epoch, NamespaceId, SessionId
from ..ports.timer_store import DueTimer
from ..runtime import OrchestratorRuntime

# How long past its due time a timer's session state survives: room for a runner that delivers it late.
DEFAULT_TIMER_GRACE = timedelta(hours=1)


class SessionTimers:
    __slots__ = ('_runtime', '_session_id', '_namespace_id', '_epoch', '_grace')

    def __init__(
        self,
        runtime: OrchestratorRuntime,
        *,
        session_id: SessionId,
        namespace_id: NamespaceId,
        epoch: Epoch | None,
        grace: timedelta = DEFAULT_TIMER_GRACE,
    ) -> None:
        self._runtime = runtime
        self._session_id = session_id
        self._namespace_id = namespace_id
        self._epoch = epoch
        self._grace = grace

    async def arm(self, key: str, due_at: datetime, data_point: BaseDataPoint[Any]) -> None:
        """Deliver ``data_point`` to the session at ``due_at``; arming ``key`` again moves it."""
        keep_until = due_at + self._grace
        await self._runtime.store.extend_ttl(self._session_id, keep_until)
        await self._runtime.inbox.extend_ttl(self._session_id, keep_until)
        await self._runtime.lock.extend_ttl(self._session_id, keep_until)
        timer = DueTimer(self._session_id, self._namespace_id, key, due_at, data_point)
        await self._runtime.timers.arm(timer, epoch=self._epoch)

    async def cancel(self, key: str) -> None:
        """Cancel the timer ``key``, if armed."""
        await self._runtime.timers.cancel(self._session_id, key, epoch=self._epoch)
