"""``MaintenanceRunner`` — the host's periodic backstop passes, run on every pod.

The sweep pass re-drives stalled sessions, then calls the host's hook. Every pod runs the loop, but the
pass takes a cluster-wide token first, so each pass runs on one pod per interval. The host starts the
runner with its manager and calls ``stop`` before closing the clients the runtime's adapters use.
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
from .manager import SessionOrchestrationManager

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
        self._rng = rng or random.Random()
        self._sweep_task: asyncio.Task[None] | None = None

    def start(self) -> None:
        """Run the sweep loop as a background task of the running event loop."""
        self._sweep_task = asyncio.create_task(self._run_sweep_loop())

    async def stop(self) -> None:
        """Cancel the loop and wait for it to unwind, interrupting a pass in progress."""
        if self._sweep_task is None:
            return
        self._sweep_task.cancel()
        await asyncio.gather(self._sweep_task, return_exceptions=True)
        self._sweep_task = None

    async def run_sweep_pass(self, now: datetime) -> None:
        """Run one sweep pass, unless another pod holds this interval's token."""
        await self._sweep(now)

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
        if self._sweep_hook is not None:
            try:
                # Bounded on the event loop, as an operator's run is: the hook is work in flight, not scheduled time.
                await asyncio.wait_for(self._sweep_hook(now), timeout=self._sweep_hook_timeout.total_seconds())
            except Exception:
                logger.exception('The sweep hook failed or timed out')
                succeeded = False
        logger.log('INFO' if resumed else 'DEBUG', 'Sweep pass finished', resumed=resumed, succeeded=succeeded)
        return succeeded
