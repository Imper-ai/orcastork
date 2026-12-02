"""The ``TimerStore`` port — durable per-session timers that deliver a DataPoint when they come due.

A timer is keyed by ``(session_id, key)``: arming it again moves its due time and replaces its DataPoint.
``claim_due`` hands each due timer to one caller for ``claim_ttl``, so runners on several pods split the
due timers between them, and a claimer that dies leaves its timers to reappear once the claim lapses.
The claimer delivers the DataPoint, then calls ``remove``, which keeps a timer re-armed in the meantime.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol

from ..datapoints import BaseDataPoint
from ..ids import Epoch, NamespaceId, SessionId


@dataclass(frozen=True)
class DueTimer:
    session_id: SessionId
    namespace_id: NamespaceId
    key: str
    due_at: datetime
    data_point: BaseDataPoint[Any]


class TimerStore(Protocol):
    async def arm(self, timer: DueTimer, *, epoch: Epoch | None) -> None:
        """Upsert the timer by ``(session_id, key)``; a re-arm moves its due time.

        Fenced like a ``DataPointStore`` write against the session's stored epoch: a stale ``epoch`` raises
        :class:`~orcastork.exceptions.StaleEpochError` with nothing written. ``None`` is the host's arm,
        which holds no epoch and is not fenced.
        """
        ...

    async def cancel(self, session_id: SessionId, key: str, *, epoch: Epoch | None) -> None:
        """Remove the timer, if armed; fenced like ``arm``."""
        ...

    async def claim_due(self, now: datetime, limit: int, claim_ttl: timedelta) -> list[DueTimer]:
        """Up to ``limit`` timers due at ``now``, oldest due first, each hidden from other claims for ``claim_ttl``."""
        ...

    async def remove(self, timer: DueTimer) -> None:
        """Remove a delivered timer, unless it was re-armed since the claim: that one stays, due at its new time."""
        ...
