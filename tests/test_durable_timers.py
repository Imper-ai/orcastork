"""TMR — durable timers: arming them, and the runner's timer pass that delivers them."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import ExitStack
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch

from fakeredis.aioredis import FakeRedis

from orcastork.adapters.redis import build_redis_runtime
from orcastork.datapoints import DataPointEmission
from orcastork.flow import FlowDefinition
from orcastork.ids import NamespaceId, OperatorId, SessionId
from orcastork.manager import MaintenanceRunner, SessionOrchestrationManager
from orcastork.operators import DEFAULT_TIMER_GRACE, Operator, OperatorContext, OperatorPolicy
from orcastork.orchestrator import SessionStatus
from orcastork.ports.timer_store import DueTimer
from orcastork.runtime import OrchestratorRuntime, build_in_memory_runtime

from .doubles.clock import FakeClock
from .doubles.datapoints import (
    ChatAnswerDataPoint,
    EmailDataPoint,
    IpDataPoint,
    RiskDataPoint,
    chat_answer,
    ip,
    work_email,
)
from .doubles.operators import make_operator
from .doubles.redis_support import TimeControlledServer

SID = SessionId('tmr-session')
NAMESPACE = NamespaceId('tmr-namespace')
# A bound on how long a test waits for something the engine must do on its own; never a pacing sleep.
_GUARD_SECONDS = 5.0
# Long enough that a timer firing hours later still finds the session inside its budget.
_SESSION_DEADLINE = timedelta(days=7).total_seconds()
_FAR_FUTURE = timedelta(days=365)


def _scorer(delivered: asyncio.Event | None = None) -> type[Operator]:
    def emit(_ctx: OperatorContext) -> Iterable[DataPointEmission]:
        if delivered is not None:
            delivered.set()
        return [RiskDataPoint.emit(0.3)]

    return make_operator('scorer', depends_on={ChatAnswerDataPoint}, produces={RiskDataPoint}, emit_factory=emit)


def _parking_flow(*operators: type[Operator]) -> FlowDefinition:
    """Parks after its seed until a chat answer arrives, then completes."""
    return FlowDefinition(
        name='tmr-flow',
        operators=operators or (_scorer(),),
        completes_when=RiskDataPoint,
        park_after=5.0,
        session_deadline=_SESSION_DEADLINE,
    )


def _arming_operator(due_at: datetime, runs: list[int] | None = None) -> type[Operator]:
    class _Arming(Operator):
        policy = OperatorPolicy(rerun_on_new_data=False)
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({IpDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            if runs is not None:
                runs.append(ctx.epoch)
            await ctx.arm_timer('nudge', due_at, chat_answer('late'))
            yield IpDataPoint.emit('203.0.113.7')

    _Arming.operator_id = OperatorId('arming')
    return _Arming


def _runner(
    manager: SessionOrchestrationManager, clock: FakeClock, flow: FlowDefinition, **kwargs: Any
) -> MaintenanceRunner:
    return MaintenanceRunner(manager, lambda _session_id: flow, clock=clock, rng=random.Random(7), **kwargs)


async def _arm(manager: SessionOrchestrationManager, session_id: SessionId, due_at: datetime) -> None:
    await manager.arm_timer(
        session_id=session_id, namespace_id=NAMESPACE, key='nudge', due_at=due_at, data_point=chat_answer('late')
    )


async def _settle() -> None:
    """Wait out the session drives a timer pass started in the background."""
    async with asyncio.timeout(_GUARD_SECONDS):
        await asyncio.gather(*(asyncio.all_tasks() - {asyncio.current_task()}))


async def _values(runtime: OrchestratorRuntime, session_id: SessionId = SID) -> set[Any]:
    return {data_point.value for data_point in (await runtime.store.snapshot(session_id)).all()}


async def _armed(runtime: OrchestratorRuntime, now: datetime) -> list[DueTimer]:
    return await runtime.timers.claim_due(now + _FAR_FUTURE, 100, timedelta(seconds=30))


async def test_a_due_timer_resumes_a_parked_session_and_delivers_its_data_point(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _parking_flow()
    parked = await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    await _arm(manager, SID, fake_clock.now() + timedelta(hours=2))

    fake_clock.advance(timedelta(hours=2).total_seconds())
    claimed = await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert parked.status is SessionStatus.PARKED
    assert claimed == 1
    assert await runtime.lock.is_complete(SID)
    assert 'late' in await _values(runtime)
    assert await _armed(runtime, fake_clock.now()) == []


async def test_a_timer_of_a_completed_session_is_dropped(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = FlowDefinition(name='tmr-flow', operators=(_scorer(),))
    completed = await manager.start_session(
        session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[chat_answer('first')]
    )
    await _arm(manager, SID, fake_clock.now())

    claimed = await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())

    assert completed.status is SessionStatus.COMPLETED
    assert claimed == 1
    assert await runtime.inbox.pending_count(SID) == 0
    assert await _armed(runtime, fake_clock.now()) == []


async def test_a_timer_of_a_session_with_no_state_is_dropped_without_recreating_it(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    await _arm(manager, SID, fake_clock.now())

    claimed = await _runner(manager, fake_clock, _parking_flow()).run_timer_pass(fake_clock.now())
    await _settle()

    assert claimed == 1
    assert await runtime.lock.current_epoch(SID) == 0
    assert await runtime.inbox.pending_count(SID) == 0
    assert await runtime.inbox.find_pending(10) == ()
    assert await _values(runtime) == set()
    assert await _armed(runtime, fake_clock.now()) == []


async def test_a_timer_armed_past_the_session_ttl_still_fires(
    redis_server: TimeControlledServer, redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    state_ttl = timedelta(minutes=1)
    runtime = build_redis_runtime(redis_client, state_ttl_ms=state_ttl // timedelta(milliseconds=1), clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    due_in = state_ttl * 10
    arming_runs: list[int] = []
    # After it arms, the run creates keys (its watermark) and writes the state again.
    flow = _parking_flow(_arming_operator(fake_clock.now() + due_in, arming_runs), _scorer())
    parked = await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])

    redis_server.advance(due_in.total_seconds())
    fake_clock.advance(due_in.total_seconds())
    claimed = await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert parked.status is SessionStatus.PARKED
    assert claimed == 1
    assert await runtime.lock.is_complete(SID)
    assert await _values(runtime) >= {work_email().value, '203.0.113.7', 'late'}
    assert arming_runs == [1]
    assert await _armed(runtime, fake_clock.now()) == []


async def test_keys_created_or_reset_after_an_arm_keep_its_extension(
    redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    state_ttl = timedelta(minutes=1)
    runtime = build_redis_runtime(redis_client, state_ttl_ms=state_ttl // timedelta(milliseconds=1), clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    due_in = state_ttl * 10
    flow = _parking_flow(_arming_operator(fake_clock.now() + due_in), _scorer())
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    # Resumed at epoch 2, which resets the store's and the inbox's epoch keys.
    resumed = await manager.deliver(session_id=SID, namespace_id=NAMESPACE, data_point=ip(), flow=flow)

    assert resumed is not None and resumed.status is SessionStatus.PARKED and resumed.epoch == 2
    for key in (f'wm:{SID}', f'epoch:{SID}', f'inbox_epoch:{SID}', f'timers:{SID}'):
        assert await redis_client.pttl(key) > due_in // timedelta(milliseconds=1), key


async def test_the_timer_hash_outlives_its_due_time_by_the_grace_when_the_state_ttl_is_shorter(
    redis_server: TimeControlledServer, redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    # Frozen, so the PTTL read back is exactly the expiry the arm set.
    redis_server.advance(0)
    state_ttl = timedelta(minutes=1)
    runtime = build_redis_runtime(redis_client, state_ttl_ms=state_ttl // timedelta(milliseconds=1), clock=fake_clock)
    due_in = timedelta(minutes=5)

    await _arm(SessionOrchestrationManager(runtime), SID, fake_clock.now() + due_in)

    assert await redis_client.pttl(f'timers:{SID}') >= (due_in + DEFAULT_TIMER_GRACE) // timedelta(milliseconds=1)


async def test_a_timer_of_a_session_that_took_no_input_fires_after_the_state_ttl(
    redis_server: TimeControlledServer, redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    state_ttl = timedelta(minutes=1)
    runtime = build_redis_runtime(redis_client, state_ttl_ms=state_ttl // timedelta(milliseconds=1), clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _parking_flow()
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    # A resume with no input slides the session's other keys; its inbox stream must slide with them.
    redis_server.advance(50)
    fake_clock.advance(50)
    await manager.resume(session_id=SID, namespace_id=NAMESPACE, flow=flow)
    redis_server.advance(20)
    fake_clock.advance(20)
    due_in = state_ttl * 10
    await _arm(manager, SID, fake_clock.now() + due_in)

    redis_server.advance(due_in.total_seconds())
    fake_clock.advance(due_in.total_seconds())
    await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert await runtime.lock.is_complete(SID)
    assert 'late' in await _values(runtime)


async def test_a_timer_of_a_session_whose_inbox_expired_is_dropped_without_recreating_it(
    redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    runtime = build_redis_runtime(redis_client, clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _parking_flow()
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    await _arm(manager, SID, fake_clock.now())
    await redis_client.delete(f'inbox:{SID}')

    claimed = await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert claimed == 1
    assert not await redis_client.exists(f'inbox:{SID}')
    assert await runtime.inbox.find_pending(10) == ()
    assert await _armed(runtime, fake_clock.now()) == []


async def test_a_session_completed_after_arming_stays_complete_until_its_timer_fires(
    redis_server: TimeControlledServer, redis_client: FakeRedis, fake_clock: FakeClock
) -> None:
    state_ttl = timedelta(minutes=1)
    runtime = build_redis_runtime(redis_client, state_ttl_ms=state_ttl // timedelta(milliseconds=1), clock=fake_clock)
    manager = SessionOrchestrationManager(runtime)
    flow = _parking_flow()
    due_in = state_ttl * 10
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    await _arm(manager, SID, fake_clock.now() + due_in)
    await manager.deliver(session_id=SID, namespace_id=NAMESPACE, data_point=chat_answer('first'), flow=flow)

    redis_server.advance(due_in.total_seconds())
    fake_clock.advance(due_in.total_seconds())
    await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert await runtime.lock.is_complete(SID)
    assert 'late' not in await _values(runtime)


async def test_two_runners_deliver_a_due_timer_once(redis_server: TimeControlledServer, fake_clock: FakeClock) -> None:
    clients = [FakeRedis(server=redis_server, decode_responses=True) for _ in range(2)]
    runtimes = [build_redis_runtime(client, clock=fake_clock) for client in clients]
    managers = [SessionOrchestrationManager(runtime) for runtime in runtimes]
    flow = _parking_flow()
    appended: list[SessionId] = []
    try:
        await managers[0].start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
        await _arm(managers[0], SID, fake_clock.now())
        with ExitStack() as stack:
            for runtime in runtimes:
                original = runtime.inbox.append_if_exists

                async def counting(
                    session_id: SessionId,
                    *args: Any,
                    _original: Callable[..., Awaitable[str | None]] = original,
                    **kwargs: Any,
                ) -> str | None:
                    appended.append(session_id)
                    return await _original(session_id, *args, **kwargs)

                stack.enter_context(patch.object(runtime.inbox, 'append_if_exists', counting))

            claimed = await asyncio.gather(
                *(_runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now()) for manager in managers)
            )
            await _settle()

        assert sorted(claimed) == [0, 1]
        assert appended == [SID]
        assert await runtimes[0].lock.is_complete(SID)
    finally:
        for client in clients:
            await client.aclose()


async def test_a_full_batch_is_drained_without_waiting(fake_clock: FakeClock) -> None:
    manager = SessionOrchestrationManager(build_in_memory_runtime(fake_clock))
    for index in range(5):
        await _arm(manager, SessionId(f'tmr-expired-{index}'), fake_clock.now())
    original = manager.deliver_due_timers
    passes: list[tuple[datetime, int]] = []
    fourth_pass = asyncio.Event()

    async def recording(*, now: datetime, **kwargs: Any) -> int:
        claimed = await original(now=now, **kwargs)
        passes.append((now, claimed))
        if len(passes) == 4:
            fourth_pass.set()
        return claimed

    runner = _runner(manager, fake_clock, _parking_flow(), timer_batch_size=2)
    with patch.object(manager, 'deliver_due_timers', recording):
        runner.start()
        async with asyncio.timeout(_GUARD_SECONDS):
            await fourth_pass.wait()
        await runner.stop()

    [(first, _), (second, _), (third, _), (fourth, _)] = passes[:4]
    assert [claimed for _, claimed in passes[:4]] == [2, 2, 1, 0]
    assert first == second == third < fourth


async def test_a_hanging_sweep_hook_does_not_delay_a_due_timer(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    delivered = asyncio.Event()
    flow = _parking_flow(_scorer(delivered))
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    hook_started = asyncio.Event()
    hook_returned = False

    async def hanging_hook(_now: datetime) -> None:
        nonlocal hook_returned
        hook_started.set()
        await asyncio.Event().wait()
        hook_returned = True

    runner = _runner(manager, fake_clock, flow, sweep_hook=hanging_hook, sweep_hook_timeout=timedelta(hours=1))
    runner.start()
    try:
        async with asyncio.timeout(_GUARD_SECONDS):
            await hook_started.wait()
            await _arm(manager, SID, fake_clock.now())
            await delivered.wait()
    finally:
        await runner.stop()
    await _settle()

    assert not hook_returned
    assert await runtime.lock.is_complete(SID)


async def test_close_cancels_a_timer_driven_run_and_releases_its_lease(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    started = asyncio.Event()

    class _Blocking(Operator):
        policy = OperatorPolicy(rerun_on_new_data=False, timeout=timedelta(hours=1))
        depends_on = frozenset({ChatAnswerDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, _ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            started.set()
            await asyncio.Event().wait()
            yield RiskDataPoint.emit(0.3)

    _Blocking.operator_id = OperatorId('blocking')
    flow = _parking_flow(_Blocking)
    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    await _arm(manager, SID, fake_clock.now())
    await _runner(manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    async with asyncio.timeout(_GUARD_SECONDS):
        await started.wait()
    assert await runtime.lock.is_held(SID)

    async with asyncio.timeout(_GUARD_SECONDS):
        await manager.close()
        await manager.close()

    assert manager._drive_tasks == set()
    assert not await runtime.lock.is_held(SID)
    assert not await runtime.lock.is_complete(SID)


async def test_an_operator_arms_a_timer_from_its_context(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    manager = SessionOrchestrationManager(runtime)
    due_at = fake_clock.now() + timedelta(hours=1)
    flow = _parking_flow(_arming_operator(due_at), _scorer())

    await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])

    assert await _armed(runtime, fake_clock.now()) == [DueTimer(SID, NAMESPACE, 'nudge', due_at, chat_answer('late'))]
