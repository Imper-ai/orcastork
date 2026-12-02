"""MNT — MaintenanceRunner: the sweep pass, its token, its hook and its loop."""

from __future__ import annotations

import asyncio
import random
from datetime import datetime, timedelta
from typing import Any

from fakeredis.aioredis import FakeRedis

from orcastork.adapters.redis import build_redis_runtime
from orcastork.flow import FlowDefinition
from orcastork.ids import NamespaceId, SessionId
from orcastork.manager import MaintenanceRunner, SessionOrchestrationManager
from orcastork.runtime import build_in_memory_runtime

from .doubles.clock import FakeClock
from .doubles.datapoints import T0, EmailDataPoint, RiskDataPoint, TriggerDataPoint, risk, work_email
from .doubles.logs import capture_logs
from .doubles.operators import make_operator
from .doubles.redis_support import TimeControlledServer

SID = SessionId('mnt-session')
NAMESPACE = NamespaceId('mnt-namespace')
INTERVAL = timedelta(seconds=60)
PAST_LOCK_TTL = 31.0


def _flow() -> FlowDefinition:
    scorer = make_operator('scorer', depends_on={EmailDataPoint}, produces={RiskDataPoint}, emits=[risk()])
    return FlowDefinition(name='mnt-flow', operators=(scorer,))


def _runner(
    manager: SessionOrchestrationManager, clock: FakeClock, flow: FlowDefinition, **kwargs: Any
) -> MaintenanceRunner:
    return MaintenanceRunner(manager, lambda _session_id: flow, clock=clock, rng=random.Random(7), **kwargs)


async def test_the_sweep_pass_redrives_stalled_sessions_then_calls_the_hook(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    # The owner died holding unread input, and the delivering pod's recheck died with it.
    epoch = await runtime.lock.acquire(SID, namespace_id=NAMESPACE)
    await runtime.store.write(SID, [work_email()], epoch=epoch)
    fake_clock.advance(PAST_LOCK_TTL)
    trigger = TriggerDataPoint(value='late', retrieved_by='op', first_retrieved=T0, last_retrieved=T0)
    await manager.append_input(session_id=SID, namespace_id=NAMESPACE, data_point=trigger)
    seen: list[tuple[datetime, bool]] = []

    async def hook(now: datetime) -> None:
        seen.append((now, await runtime.lock.is_complete(SID)))

    now = fake_clock.now()
    await _runner(manager, fake_clock, _flow(), sweep_hook=hook).run_sweep_pass(now)

    assert seen == [(now, True)]
    assert await runtime.inbox.find_pending(10) == ()


async def test_a_failing_hook_is_logged_and_the_next_pass_runs(fake_clock: FakeClock) -> None:
    manager = SessionOrchestrationManager(build_in_memory_runtime(fake_clock))
    calls = 0
    second_call = asyncio.Event()

    async def hook(_now: datetime) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            second_call.set()
        raise ValueError('hook broke')

    runner = _runner(manager, fake_clock, _flow(), sweep_interval=INTERVAL, sweep_hook=hook)
    with capture_logs('ERROR') as records:
        runner.start()
        async with asyncio.timeout(5):
            await second_call.wait()
        await runner.stop()

    failures = [record for record in records if record['message'] == 'The sweep hook failed or timed out']
    assert len(failures) >= 2
    assert isinstance(failures[0]['exception'].value, ValueError)


async def test_a_hook_past_its_timeout_is_cancelled(fake_clock: FakeClock) -> None:
    manager = SessionOrchestrationManager(build_in_memory_runtime(fake_clock))
    cancelled = False

    async def hook(_now: datetime) -> None:
        nonlocal cancelled
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    runner = _runner(manager, fake_clock, _flow(), sweep_hook=hook, sweep_hook_timeout=timedelta(milliseconds=10))
    with capture_logs('ERROR') as records:
        await runner.run_sweep_pass(fake_clock.now())

    assert cancelled
    assert [record['message'] for record in records] == ['The sweep hook failed or timed out']
    assert isinstance(records[0]['exception'].value, TimeoutError)


async def test_a_single_runner_runs_a_pass_on_each_wait(fake_clock: FakeClock) -> None:
    manager = SessionOrchestrationManager(build_in_memory_runtime(fake_clock))
    pass_times: list[datetime] = []
    third_pass = asyncio.Event()

    async def hook(now: datetime) -> None:
        pass_times.append(now)
        if len(pass_times) == 3:
            third_pass.set()

    runner = _runner(manager, fake_clock, _flow(), sweep_interval=INTERVAL, sweep_hook=hook)
    runner.start()
    async with asyncio.timeout(5):
        await third_pass.wait()
    await runner.stop()

    # A skipped pass would leave a gap of two waits, at least 1.8 intervals.
    gaps = [later - earlier for earlier, later in zip(pass_times, pass_times[1:], strict=False)]
    assert all(INTERVAL * 0.9 <= gap <= INTERVAL * 1.1 for gap in gaps)


async def test_two_runners_run_one_sweep_pass_per_interval(
    redis_server: TimeControlledServer, fake_clock: FakeClock
) -> None:
    calls: list[datetime] = []
    flow = _flow()

    async def hook(now: datetime) -> None:
        calls.append(now)

    clients = [FakeRedis(server=redis_server, decode_responses=True) for _ in range(2)]
    runners = [
        _runner(
            SessionOrchestrationManager(build_redis_runtime(client, clock=fake_clock)),
            fake_clock,
            flow,
            sweep_interval=INTERVAL,
            sweep_hook=hook,
        )
        for client in clients
    ]
    try:
        for runner in runners:
            await runner.run_sweep_pass(fake_clock.now())
        assert len(calls) == 1

        redis_server.advance(INTERVAL.total_seconds() + 1)
        for runner in runners:
            await runner.run_sweep_pass(fake_clock.now())
        assert len(calls) == 2
    finally:
        for client in clients:
            await client.aclose()


async def test_stop_cancels_the_loop(fake_clock: FakeClock) -> None:
    manager = SessionOrchestrationManager(build_in_memory_runtime(fake_clock))
    passes = 0
    first_pass = asyncio.Event()

    async def hook(_now: datetime) -> None:
        nonlocal passes
        passes += 1
        first_pass.set()

    runner = _runner(manager, fake_clock, _flow(), sweep_hook=hook)
    runner.start()
    async with asyncio.timeout(5):
        await first_pass.wait()
    await runner.stop()
    passes_at_stop = passes
    for _ in range(50):
        fake_clock.advance(INTERVAL.total_seconds())
        await asyncio.sleep(0)

    assert passes == passes_at_stop
