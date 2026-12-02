"""ORPH — the sweep resumes sessions whose pod died mid-run, through the lock's running index."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

import pytest
from fakeredis.aioredis import FakeRedis

from orcastork.adapters.memory import InMemorySessionLock
from orcastork.adapters.redis import build_redis_runtime
from orcastork.datapoints import DataPointEmission
from orcastork.exceptions import StaleEpochError
from orcastork.flow import FlowDefinition
from orcastork.ids import Epoch, NamespaceId, OperatorId, Revision, SessionId
from orcastork.manager import MaintenanceRunner, SessionOrchestrationManager
from orcastork.operators import Operator, OperatorContext, OperatorPolicy
from orcastork.orchestrator import OrchestratorResult, SessionStatus
from orcastork.ports import RunningSession
from orcastork.runtime import OrchestratorRuntime, build_in_memory_runtime

from .doubles.clock import FakeClock
from .doubles.datapoints import ChatAnswerDataPoint, EmailDataPoint, RiskDataPoint, risk, work_email
from .doubles.logs import capture_logs
from .doubles.operators import make_operator
from .doubles.redis_support import TimeControlledServer

SID = SessionId('orph-session')
NAMESPACE = NamespaceId('orph-namespace')
# Past the 30s lock TTL and the default 10s grace.
PAST_TTL_AND_GRACE = 41.0


def _flow(**kwargs: Any) -> FlowDefinition:
    scorer = make_operator('scorer', depends_on={EmailDataPoint}, produces={RiskDataPoint}, emits=[risk()])
    return FlowDefinition(name='orph-flow', operators=(scorer,), **kwargs)


def _runner(manager: SessionOrchestrationManager, clock: FakeClock, flow: FlowDefinition) -> MaintenanceRunner:
    return MaintenanceRunner(manager, lambda _session_id: flow, clock=clock, rng=random.Random(7))


class _StoreUnreachableError(ConnectionError):
    pass


async def _nothing(_lock: InMemorySessionLock, _session_id: SessionId) -> None:
    return None


class _RacingLock(InMemorySessionLock):
    """A lock where something happens to each session between the sweep's index read and its checks."""

    def __init__(self, clock: FakeClock, race: Callable[[InMemorySessionLock, SessionId], Awaitable[None]]) -> None:
        super().__init__(clock)
        self._race = race
        self.race_after_held_check: Callable[[InMemorySessionLock, SessionId], Awaitable[None]] = _nothing
        self.recorded_resumes = 0

    async def find_expired_running(self, before: datetime, limit: int) -> list[RunningSession]:
        running = await super().find_expired_running(before, limit)
        for session in running:
            await self._race(self, session.session_id)
        return running

    async def is_held(self, session_id: SessionId) -> bool:
        held = await super().is_held(session_id)
        await self.race_after_held_check(self, session_id)
        return held

    async def record_resume(self, session_id: SessionId, *, epoch: Epoch, resume_count: int) -> bool:
        self.recorded_resumes += 1
        return await super().record_resume(session_id, epoch=epoch, resume_count=resume_count)


def _fail_store_reads(runtime: OrchestratorRuntime, monkeypatch: pytest.MonkeyPatch, times: int | None) -> list[int]:
    """Make the run's first store read raise ``times`` times (``None``: always); returns the failure count."""
    failures = [0]
    revision = runtime.store.revision

    async def unreachable_revision(session_id: SessionId) -> Revision:
        if times is None or failures[0] < times:
            failures[0] += 1
            raise _StoreUnreachableError('store unreachable')
        return await revision(session_id)

    monkeypatch.setattr(runtime.store, 'revision', unreachable_revision)
    return failures


async def _run_died_mid_run(runtime: OrchestratorRuntime) -> None:
    """A pod took the session and wrote to it, then died without releasing it."""
    epoch = await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    await runtime.store.write(SID, [work_email()], epoch=epoch)


async def test_a_session_whose_pod_died_mid_run_is_resumed_by_the_sweep(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    await _run_died_mid_run(runtime)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    await _runner(manager, fake_clock, _flow()).run_sweep_pass(fake_clock.now())

    assert await runtime.lock.is_complete(SID)
    assert await runtime.lock.find_expired_running(fake_clock.now() + timedelta(days=1), 10) == []


async def test_a_parked_session_is_not_in_the_running_index(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    answer_handler = make_operator(
        'answer_handler', depends_on={ChatAnswerDataPoint}, produces={RiskDataPoint}, emits=[risk(0.9)]
    )
    flow = FlowDefinition(
        name='orph-parking-flow', operators=(answer_handler,), completes_when=RiskDataPoint, park_after=20.0
    )
    parked = await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    assert parked.status is SessionStatus.PARKED
    fake_clock.advance(PAST_TTL_AND_GRACE)

    assert await runtime.lock.find_expired_running(fake_clock.now(), 10) == []
    assert await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: flow) == 0


async def test_a_held_session_is_left_alone(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    epoch = await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    # A slow run, renewing well past the lock TTL.
    for _ in range(5):
        fake_clock.advance(20.0)
        await runtime.lock.renew(SID, epoch=epoch)

    assert await runtime.lock.find_expired_running(fake_clock.now(), 10) == []
    assert await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: _flow()) == 0
    assert await runtime.lock.current_epoch(SID) == epoch


async def test_a_completed_session_leaves_the_index(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    result = await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=_flow(), seed=[work_email()])
    assert result.status is SessionStatus.COMPLETED
    fake_clock.advance(PAST_TTL_AND_GRACE)

    assert await runtime.lock.find_expired_running(fake_clock.now(), 10) == []


async def test_a_session_resumed_max_resumes_times_is_marked_complete_and_unindexed(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    resumes = 0

    async def resume_on_a_pod_that_dies(**kwargs: Any) -> OrchestratorResult | None:
        nonlocal resumes
        resumes += 1
        await runtime.lock.acquire(kwargs['session_id'], namespace_id=kwargs['namespace_id'])
        return None

    monkeypatch.setattr(manager, 'resume', resume_on_a_pod_that_dies)
    await _run_died_mid_run(runtime)
    flow = _flow()

    with capture_logs('ERROR') as records:
        for _ in range(4):
            fake_clock.advance(PAST_TTL_AND_GRACE)
            await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: flow)

    assert resumes == 3
    assert await runtime.lock.is_complete(SID)
    assert await runtime.lock.find_expired_running(fake_clock.now() + timedelta(days=1), 10) == []
    assert [record['message'] for record in records] == [
        'Session lost its pod on every resume; marked complete without resuming it again'
    ]


async def test_an_entry_whose_state_expired_leaves_the_index(
    redis_client: FakeRedis, redis_server: TimeControlledServer, fake_clock: FakeClock
) -> None:
    runtime = build_redis_runtime(redis_client, state_ttl_ms=60_000, clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    redis_server.advance(61.0)
    assert await runtime.lock.current_epoch(SID) == 0

    resumed = await manager.resume_orphans(now=redis_server.now(), limit=10, flow_for=lambda _session_id: _flow())

    assert resumed == 0
    assert await runtime.lock.find_expired_running(redis_server.now(), 10) == []


async def test_a_superseded_run_cannot_unindex_the_new_owner(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    superseded = await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    await runtime.store.write(SID, [work_email()], epoch=superseded)
    fake_clock.advance(PAST_TTL_AND_GRACE)
    # The new owner takes the session and its pod dies; the superseded run then parks.
    await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    await runtime.lock.release(SID, epoch=superseded, unindex=True)
    with pytest.raises(StaleEpochError):
        await runtime.lock.mark_complete(SID, epoch=superseded)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    resumed = await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: _flow())

    assert resumed == 1
    assert await runtime.lock.is_complete(SID)


async def test_a_run_that_raises_is_resumed_by_the_sweep(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _flow()
    _fail_store_reads(runtime, monkeypatch, times=1)
    with pytest.raises(_StoreUnreachableError):
        await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    assert not await runtime.lock.is_held(SID)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    await _runner(manager, fake_clock, flow).run_sweep_pass(fake_clock.now())

    assert await runtime.lock.is_complete(SID)


async def test_a_run_that_always_raises_is_marked_complete_after_max_resumes(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _flow()
    failures = _fail_store_reads(runtime, monkeypatch, times=None)
    with pytest.raises(_StoreUnreachableError):
        await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])

    with capture_logs('ERROR') as records:
        for _ in range(4):
            fake_clock.advance(PAST_TTL_AND_GRACE)
            await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: flow)

    assert failures == [4]
    assert await runtime.lock.is_complete(SID)
    assert await runtime.lock.find_expired_running(fake_clock.now() + timedelta(days=1), 10) == []
    assert [record['message'] for record in records].count(
        'Session lost its pod on every resume; marked complete without resuming it again'
    ) == 1


async def test_a_session_taken_after_the_index_read_is_left_to_its_owner(fake_clock: FakeClock) -> None:
    async def another_pod_takes_it(lock: InMemorySessionLock, session_id: SessionId) -> None:
        await lock.acquire(session_id, namespace_id=NAMESPACE)

    lock = _RacingLock(fake_clock, another_pod_takes_it)
    runtime = replace(build_in_memory_runtime(fake_clock), lock=lock)
    manager = SessionOrchestrationManager(runtime)
    await _run_died_mid_run(runtime)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    resumed = await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: _flow())

    assert resumed == 0
    assert lock.recorded_resumes == 0
    assert await lock.current_epoch(SID) == 2


async def test_a_session_completed_after_the_index_read_leaves_the_index(fake_clock: FakeClock) -> None:
    async def its_owner_completes_it(lock: InMemorySessionLock, session_id: SessionId) -> None:
        await lock.mark_complete(session_id, epoch=await lock.current_epoch(session_id))

    lock = _RacingLock(fake_clock, its_owner_completes_it)
    runtime = replace(build_in_memory_runtime(fake_clock), lock=lock)
    manager = SessionOrchestrationManager(runtime)
    await _run_died_mid_run(runtime)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    resumed = await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: _flow())

    assert resumed == 0
    assert lock.recorded_resumes == 0
    assert await lock.find_expired_running(fake_clock.now(), 10) == []


async def test_a_run_cancelled_on_every_resume_is_not_capped(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    started, finish = asyncio.Event(), asyncio.Event()

    class _Waits(Operator):
        policy = OperatorPolicy(rerun_on_new_data=False)
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, _ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            started.set()
            await finish.wait()
            yield RiskDataPoint.emit(0.5)

    _Waits.operator_id = OperatorId('waits')
    flow = FlowDefinition(name='orph-waiting-flow', operators=(_Waits,))
    await _run_died_mid_run(runtime)

    # Each resume is stopped by a graceful shutdown of its pod.
    for _ in range(3):
        fake_clock.advance(PAST_TTL_AND_GRACE)
        started.clear()
        sweep = asyncio.create_task(
            manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: flow)
        )
        await asyncio.wait_for(started.wait(), 5)
        sweep.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sweep

    finish.set()
    fake_clock.advance(PAST_TTL_AND_GRACE)
    with capture_logs('ERROR') as records:
        resumed = await manager.resume_orphans(now=fake_clock.now(), limit=10, flow_for=lambda _session_id: flow)

    assert resumed == 1
    assert await runtime.lock.is_complete(SID)
    assert records == []


async def test_a_capped_session_taken_after_the_held_check_is_not_marked_complete(fake_clock: FakeClock) -> None:
    async def another_pod_takes_it(lock: InMemorySessionLock, session_id: SessionId) -> None:
        await lock.acquire(session_id, namespace_id=NAMESPACE)

    lock = _RacingLock(fake_clock, _nothing)
    lock.race_after_held_check = another_pod_takes_it
    runtime = replace(build_in_memory_runtime(fake_clock), lock=lock)
    manager = SessionOrchestrationManager(runtime)
    await _run_died_mid_run(runtime)
    fake_clock.advance(PAST_TTL_AND_GRACE)

    with capture_logs('ERROR') as records:
        await manager.resume_orphans(
            now=fake_clock.now(), limit=10, flow_for=lambda _session_id: _flow(), max_resumes=0
        )

    assert not await lock.is_complete(SID)
    assert await lock.current_epoch(SID) == 2
    assert [record['message'] for record in records] == ['Resuming a session whose pod died mid-run failed']
