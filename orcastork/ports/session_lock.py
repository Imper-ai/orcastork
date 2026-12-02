"""The ``SessionLock`` port — liveness lock + the fencing epoch (correctness) + completion.

Acquiring ownership grants a lock (mutual exclusion, TTL-bounded) **and** mints an epoch
strictly greater than any prior epoch for the session. The lock is only a liveness hint;
the epoch is the correctness primitive that every write path validates. The lock expires
after its TTL when the holder dies, letting a successor acquire (with a higher epoch). The
session-completion flag is co-located with the epoch counter, so marking a session done is a
single compare-and-set against the live epoch — a fenced predecessor can never finalize.

The lease operations also keep a running index: ``acquire`` enters the session scored by its lease
expiry, ``renew`` moves the score, and a parking ``release`` and ``mark_complete`` remove it, each in the
same atomic step and only for the epoch that entered it, so a superseded run can never unindex its successor.
Any other release frees the lease but keeps the entry, so a run that stopped without parking or completing is
resumed. An entry whose lease expired belongs to such a run; ``find_expired_running`` reads those.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Protocol

from ..ids import Epoch, NamespaceId, SessionId
from .change_set import RunningSession


class SessionLock(Protocol):
    async def acquire(self, session_id: SessionId, *, namespace_id: NamespaceId) -> Epoch:
        """Grant the lock, mint a strictly-increasing epoch, and index the session as running.

        The index entry carries ``namespace_id`` and the new epoch, and keeps the session's resume count.
        Raises :class:`~orcastork.exceptions.LockHeldError` if a live lease
        is already held (mutual exclusion).
        """
        ...

    async def renew(self, session_id: SessionId, *, epoch: Epoch) -> None:
        """Extend the lease TTL while held (epoch must be current), and move the index entry's expiry with it."""
        ...

    async def release(
        self, session_id: SessionId, *, epoch: Epoch, unindex: bool = False, reset_resumes: bool = False
    ) -> None:
        """Release the lock for reuse (epoch must be current).

        If ``epoch`` indexed the session, ``unindex`` (the run parked) removes it from the running index, and
        ``reset_resumes`` (the run was cancelled, a graceful stop rather than a crash) keeps it with its resume
        count back at 0.
        """
        ...

    async def current_epoch(self, session_id: SessionId) -> Epoch:
        """The highest epoch minted for the session (``0`` if never acquired)."""
        ...

    async def is_held(self, session_id: SessionId) -> bool:
        """Whether a live (un-expired) lease currently exists."""
        ...

    async def mark_complete(self, session_id: SessionId, *, epoch: Epoch) -> None:
        """Record that the session finished, gated atomically on the fencing epoch.

        The completion flag is co-located with the epoch counter, so the mark is a single
        compare-and-set: a writer whose ``epoch`` is below the current one (a fenced
        predecessor superseded by a takeover) is rejected with
        :class:`~orcastork.exceptions.StaleEpochError`. Idempotent for the
        current holder. A supervisor — even on another pod — reads :meth:`is_complete` to skip
        a finished session. The mark unindexes the session if ``epoch`` indexed it.
        """
        ...

    async def is_complete(self, session_id: SessionId) -> bool:
        """Whether the session has been marked complete (a supervisor must not resume it)."""
        ...

    async def extend_ttl(self, session_id: SessionId, until: datetime) -> None:
        """Keep the epoch counter and the completion flag until at least ``until``, never shortening them.

        The counter must outlive any state fenced by it: a successor minting from an expired counter would
        start below the epoch the store holds, and every write it makes would be refused.
        """
        ...

    async def clear_complete(self, session_id: SessionId) -> None:
        """Clear the completion flag so a completed session can be re-opened.

        Called by the manager before re-opening a session for late non-ephemeral data: the
        flag is removed so the next acquire succeeds and the re-opening orchestrator can
        mark_complete again once it has re-aggregated. This does NOT reset or alter the epoch
        counter — the re-open still acquires a fresh, strictly higher epoch so the re-aggregation
        write is fenced against any stale predecessor.
        """
        ...

    async def try_take_pass(self, name: str, ttl: timedelta) -> bool:
        """Take the cluster-wide token for the maintenance pass ``name`` for ``ttl``, if no one holds it.

        ``True`` means this caller runs the pass. The token is never released: it expires after ``ttl``,
        so a holder that dies costs one pass.
        """
        ...

    async def find_expired_running(self, before: datetime, limit: int) -> list[RunningSession]:
        """Up to ``limit`` indexed sessions whose lease expired before ``before``, oldest expiry first."""
        ...

    async def record_resume(self, session_id: SessionId, *, epoch: Epoch, resume_count: int) -> bool:
        """Count one more resume iff the entry still holds ``epoch`` and ``resume_count``; ``False`` otherwise."""
        ...

    async def drop_running(self, session_id: SessionId, *, epoch: Epoch) -> None:
        """Remove the session from the running index if ``epoch`` indexed it."""
        ...
