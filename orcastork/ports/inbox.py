"""The ``Inbox`` port — durable, ordered, at-least-once session ingestion.

A stateless front door appends user-action DataPoints; the orchestrator claims them,
applies them to the store, then acks. Crash-before-ack leaves the entry reclaimable, so
delivery is at-least-once (the store's keyed-merge makes redelivery safe). Append also
publishes a push wakeup that ``wait_for_entry`` blocks on, but the wakeup only bounds
latency — delivery correctness never depends on it.

Delivery tolerates malformed wire bytes: an entry whose payload cannot be decoded is
presented as a :class:`~orcastork.ports.change_set.PoisonInboxEntry` instead
of raising, so one malformed message never blocks its batch (or crash-loops a resuming
session). Semantic deserialization failures (an unknown DataPoint type, a validation error)
propagate instead — those must fail fast, and redelivery on resume lets a newer deployment
parse them. The consumer disposes of poison entries via ``quarantine``, which removes them
from delivery while keeping them durably inspectable through ``quarantined``.

An append that names its session's namespace also enters the session in a pending-input index,
which ``find_pending`` reads oldest first. The ack or quarantine that empties the session's inbox
removes it in the same atomic step. The index is what lets a host re-drive a session whose
owner died with input unread (``SessionOrchestrationManager.redrive_stalled``) without
scanning every session.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from ..datapoints import BaseDataPoint
from ..ids import Epoch, NamespaceId, SessionId
from .change_set import DeliveredInboxEntry, PendingSession, QuarantinedEntry


class Inbox(Protocol):
    async def append(
        self, session_id: SessionId, data_point: BaseDataPoint[Any], *, namespace_id: NamespaceId | None = None
    ) -> str:
        """Append a DataPoint to the session inbox (+publish wakeup); returns the entry id.

        With ``namespace_id``, the session also enters the pending-input index, in the same atomic step,
        ordered by its oldest entry still unacked.
        """
        ...

    async def append_if_exists(
        self, session_id: SessionId, data_point: BaseDataPoint[Any], *, namespace_id: NamespaceId
    ) -> str | None:
        """Like ``append``, but only to an inbox that exists; ``None``, with nothing written, when it does not.

        A delivery that must never recreate an expired session appends through this.
        """
        ...

    async def consume(
        self, session_id: SessionId, *, max_entries: int | None = None
    ) -> tuple[DeliveredInboxEntry, ...]:
        """Claim the not-yet-delivered entries, in append order (marks them in-flight).

        An entry whose wire payload cannot be decoded is delivered as a ``PoisonInboxEntry``,
        never raised — the other entries in the batch still flow.
        """
        ...

    async def reclaim(self, session_id: SessionId) -> tuple[DeliveredInboxEntry, ...]:
        """Re-present in-flight entries that were never acked (crash recovery / redelivery).

        Undecodable entries surface as ``PoisonInboxEntry`` here too (same tolerance as
        ``consume``), so a poison entry left by a crashed predecessor cannot crash the resume.
        """
        ...

    async def ack(self, session_id: SessionId, entry_id: str, *, epoch: Epoch) -> None:
        """Acknowledge an entry after its durable apply (epoch-guarded; no-op if unknown)."""
        ...

    async def quarantine(self, session_id: SessionId, entry_id: str, *, reason: str, epoch: Epoch) -> None:
        """Remove an entry from pending delivery AND record it durably for operator inspection.

        Epoch-guarded like ``ack``; an unknown / already-disposed entry is a safe no-op (so a
        repeated quarantine never double-records).
        """
        ...

    async def quarantined(self, session_id: SessionId) -> tuple[QuarantinedEntry, ...]:
        """The session's quarantined entries, in quarantine order (a read — ops and tests)."""
        ...

    async def pending_count(self, session_id: SessionId) -> int:
        """Number of entries not yet acked (claimed or unclaimed)."""
        ...

    async def find_pending(self, limit: int) -> tuple[PendingSession, ...]:
        """Up to ``limit`` indexed sessions with entries not yet acked, oldest first (a read)."""
        ...

    async def drop_pending(self, session_id: SessionId) -> None:
        """Remove the session from the pending-input index, whatever its inbox still holds."""
        ...

    async def extend_ttl(self, session_id: SessionId, until: datetime) -> None:
        """Keep the session's inbox keys until at least ``until``, never shortening a longer expiry."""
        ...

    async def wait_for_entry(self, session_id: SessionId) -> None:
        """Block until an entry may be available — a push nudge, not delivery.

        Spurious wakeups are allowed; missed wakeups are not: an append after the call
        begins MUST wake it, and entries already pending when it is called return it
        immediately (implementations subscribe before checking, closing the race).
        Returning claims nothing — callers still drain via consume/reclaim/ack.
        """
        ...
