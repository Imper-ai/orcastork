"""``MaintenanceRunner`` — the host's periodic backstop passes, run on every pod.

The sweep pass re-drives stalled sessions, resumes the sessions whose pod died mid-run, then calls the host's
hook. Every pod runs the loop, but the pass takes a cluster-wide token first, so each pass runs on one pod per
interval. The timer pass delivers due timers in a loop of its own, so a slow sweep never holds a timer back. It
takes no token: each pod claims a share of the due timers. The host starts the runner with its manager. On
shutdown it awaits ``runner.stop()``, then ``manager.close()`` to cancel the runs the timer pass started, and
only then closes the clients the runtime's adapters use.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta

from loguru import logger

from ..clock import Clock
from ..flow import FlowDefinition
from ..ids import SessionId
from .manager import (
    DEFAULT_MAX_RESUMES,
    DEFAULT_ORPHAN_GRACE,
    DEFAULT_TIMER_CLAIM_TTL,
    SessionOrchestrationManager,
)

SweepHook = Callable[[datetime], Awaitable[None]]

_SWEEP_PASS = 'sweep'
# Shorter than a pod's shortest wait (0.9 of the interval), so a pod never finds its own token still held.
_TOKEN_SHARE_OF_INTERVAL = 0.8


class MaintenanceRunner:
    def __init__(
        self,
        manager: SessionOrchestrationManager,
        flow_for: Callable[[SessionId], FlowDefinition],
        *,
        clock: Clock,
        sweep_interval: timedelta = timedelta(seconds=60),
        sweep_batch_size: int = 100,
        sweep_hook: SweepHook | None = None,
        sweep_hook_timeout: timedelta = timedelta(seconds=30),
        failure_backoff: timedelta = timedelta(seconds=5),
        timer_interval: timedelta = timedelta(seconds=1),
        timer_batch_size: int = 100,
        timer_claim_ttl: timedelta = DEFAULT_TIMER_CLAIM_TTL,
        orphan_grace: timedelta | None = None,
        max_resumes: int = DEFAULT_MAX_RESUMES,
        rng: random.Random | None = None,
    ) -> None:
        self._manager = manager
        self._flow_for = flow_for
        self._clock = clock
        self._sweep_interval = sweep_interval
        self._sweep_batch_size = sweep_batch_size
        self._sweep_hook = sweep_hook
        self._sweep_hook_timeout = sweep_hook_timeout
        self._failure_backoff = failure_backoff
        self._timer_interval = timer_interval
        self._timer_batch_size = timer_batch_size
        self._timer_claim_ttl = timer_claim_ttl
        self._orphan_grace = DEFAULT_ORPHAN_GRACE if orphan_grace is None else orphan_grace
        self._max_resumes = max_resumes
        self._rng = rng or random.Random()
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        """Run the sweep loop and the timer loop as background tasks of the running event loop."""
        self._tasks = [asyncio.create_task(self._run_sweep_loop()), asyncio.create_task(self._run_timer_loop())]

    async def stop(self) -> None:
        """Cancel both loops and wait for them to unwind, interrupting a pass in progress."""
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    async def run_sweep_pass(self, now: datetime) -> None:
        """Run one sweep pass, unless another pod holds this interval's token."""
        await self._sweep(now)

    async def run_timer_pass(self, now: datetime) -> int:
        """Deliver up to one batch of the timers due at ``now``; returns how many it claimed."""
        return await self._manager.deliver_due_timers(
            now=now, limit=self._timer_batch_size, flow_for=self._flow_for, claim_ttl=self._timer_claim_ttl
        )

    async def _run_timer_loop(self) -> None:
        while True:
            try:
                claimed = await self.run_timer_pass(self._clock.now())
            except Exception:
                logger.exception('The timer pass failed')
                await self._clock.sleep((self._timer_interval + self._failure_backoff).total_seconds())
                continue
            # A full batch may have left due timers behind it, so the next pass runs at once.
            if not claimed or claimed < self._timer_batch_size:
                await self._clock.sleep(self._timer_interval.total_seconds())

    async def _run_sweep_loop(self) -> None:
        interval = self._sweep_interval.total_seconds()
        # Pods a deploy restarts together would otherwise line their passes up on the same second.
        await self._clock.sleep(self._rng.uniform(0, interval))
        while True:
            succeeded = await self._sweep(self._clock.now())
            backoff = 0.0 if succeeded else self._failure_backoff.total_seconds()
            await self._clock.sleep(self._rng.uniform(0.9, 1.1) * interval + backoff)

    async def _sweep(self, now: datetime) -> bool:
        """Run the pass if this pod takes the token; ``False`` when any step failed."""
        try:
            if not await self._manager.runtime.lock.try_take_pass(
                _SWEEP_PASS, self._sweep_interval * _TOKEN_SHARE_OF_INTERVAL
            ):
                logger.debug('Sweep pass skipped: another pod holds this interval')
                return True
        except Exception:
            logger.exception('Taking the sweep pass token failed')
            return False
        succeeded = True
        resumed = 0
        try:
            resumed = await self._manager.redrive_stalled(limit=self._sweep_batch_size, flow_for=self._flow_for)
        except Exception:
            logger.exception('Re-driving stalled sessions failed')
            succeeded = False
        try:
            resumed += await self._manager.resume_orphans(
                now=now,
                limit=self._sweep_batch_size,
                flow_for=self._flow_for,
                grace=self._orphan_grace,
                max_resumes=self._max_resumes,
            )
        except Exception:
            logger.exception('Resuming sessions whose pod died failed')
            succeeded = False
        if self._sweep_hook is not None:
            try:
                # Bounded on the event loop, as an operator's run is: the hook is work in flight, not scheduled time.
                await asyncio.wait_for(self._sweep_hook(now), timeout=self._sweep_hook_timeout.total_seconds())
            except Exception:
                logger.exception('The sweep hook failed or timed out')
                succeeded = False
        logger.log('INFO' if resumed else 'DEBUG', 'Sweep pass finished', resumed=resumed, succeeded=succeeded)
        return succeeded
