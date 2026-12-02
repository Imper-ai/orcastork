"""Gathering-operator retry: loop-scheduled backoff relaunch of failed runs.

A gathering operator whose policy declares ``retry`` is relaunched by the gather loop on a
backoff window (the same due-time mechanics as a debounced rerun) instead of being abandoned
on its first failure. The loop owns the window — no task ever sleeps the backoff away in-line
— so lease renewal, the session deadline, and inbox draining stay live throughout, and
quiescence waits for an armed retry rather than breaking to aggregation. The attempt count and
the owed relaunch live in the session, so a park, a takeover or a dead pod keeps them.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from itertools import count
from typing import Any

import pytest

from orcastork.aggregation import RetryPolicy, backoff_delays, run_with_retry
from orcastork.audit import AuditLogEntry, OperatorAuditInfo, OperatorOutcome
from orcastork.datapoints import DataPointEmission
from orcastork.exceptions import AggregatorDeadLetteredError, RetryLater, StaleEpochError
from orcastork.flow import FlowDefinition
from orcastork.ids import Epoch, NamespaceId, OperatorId, SessionId
from orcastork.manager import MaintenanceRunner, SessionOrchestrationManager
from orcastork.operators import Attempt, Operator, OperatorContext, OperatorPolicy
from orcastork.orchestrator import Orchestrator, SessionStatus
from orcastork.ports import EffectClaim, RetryState
from orcastork.runtime import build_in_memory_runtime
from orcastork.scheduling import RetryDue, RetryDueValue

from .doubles.clock import FakeClock
from .doubles.datapoints import EmailDataPoint, IpDataPoint, RiskDataPoint, ip, risk, work_email
from .doubles.logs import capture_logs
from .doubles.operators import make_aggregator, make_operator

SID = SessionId('retry-session')
NAMESPACE = NamespaceId('retry-namespace')
# A bound on how long a test waits for something the engine must do on its own; never a pacing sleep.
_GUARD_SECONDS = 5.0
# The state a success leaves after the first failure sequence: nothing owed, the generation kept.
_CLEARED = RetryState(0, None, in_flight=False, is_exhausted=False, generation=1)


async def _no_sleep(_delay: float) -> None:  # noqa: ARG001
    return None


def _operator_runs(entries: tuple[AuditLogEntry, ...], operator_id: OperatorId) -> list[OperatorAuditInfo]:
    return [entry.operator for entry in entries if entry.operator is not None and entry.operator_id == operator_id]


async def test_retry_relaunches_failed_operator_until_success(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts = count(1)

    def flaky(ctx: OperatorContext) -> Iterator[DataPointEmission]:  # noqa: ARG001
        yield RiskDataPoint.emit(0.5)  # emitted on every attempt — the keyed-merge makes the retry idempotent
        if next(attempts) < 3:
            raise ValueError('transient blip')

    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        produces={RiskDataPoint},
        emit_factory=flaky,
        rerun_on_new_data=False,  # never reruns on data — the retry must relaunch it anyway
        retry=RetryPolicy(max_attempts=3, base_delay=0.0),
    )
    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert result.operator_runs[OperatorId('flaky')] == 3  # two failures + the recovering attempt
    runs = _operator_runs(await runtime.audit.replay(SID), OperatorId('flaky'))
    assert [run.attempt for run in runs] == [1, 2, 3]  # every attempt is audited with its number
    assert [run.outcome for run in runs] == [
        OperatorOutcome.FAILED,
        OperatorOutcome.FAILED,
        OperatorOutcome.SUCCEEDED,
    ]
    # The failed attempts' emissions were merged and re-emitted idempotently: one identity, not three.
    assert len((await runtime.store.snapshot(SID)).of_type(RiskDataPoint)) == 1


async def test_no_retry_policy_keeps_single_failure_behavior(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    failer = make_operator('failer', depends_on={EmailDataPoint}, raise_error=ValueError('boom'))
    with capture_logs(level='ERROR') as records:
        result = await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[failer], seed=[work_email()]
        ).run()

    assert result.status is SessionStatus.COMPLETED
    assert result.operator_runs[OperatorId('failer')] == 1  # abandoned after one attempt, exactly as before
    runs = _operator_runs(await runtime.audit.replay(SID), OperatorId('failer'))
    assert [(run.outcome, run.attempt) for run in runs] == [(OperatorOutcome.FAILED, 1)]
    failure = next(record for record in records if record['extra'].get('operator_id') == OperatorId('failer'))
    assert failure['exception'] is not None  # still an ERROR with the traceback, not a retry WARNING


async def test_retry_waits_out_the_backoff_window(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    run_times: list[float] = []

    def record_then_recover(ctx: OperatorContext) -> list[RiskDataPoint]:  # noqa: ARG001
        run_times.append(fake_clock.monotonic())
        if len(run_times) == 1:
            raise ValueError('transient blip')
        return [risk()]

    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        produces={RiskDataPoint},
        emit_factory=record_then_recover,
        retry=RetryPolicy(max_attempts=2, base_delay=8.0, jitter=0.0),  # deterministic 8s first backoff
    )
    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert result.operator_runs[OperatorId('flaky')] == 2
    assert run_times[1] - run_times[0] >= 8.0  # the relaunch waited out the full backoff window


async def test_retry_exhaustion_proceeds_without_wedging(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hopeless = make_operator(
        'hopeless',
        depends_on={EmailDataPoint},
        raise_error=ValueError('persistent failure'),
        retry=RetryPolicy(max_attempts=2, base_delay=0.0),
    )
    healthy = make_operator('healthy', depends_on={EmailDataPoint}, produces={RiskDataPoint}, emits=[risk()])
    with capture_logs() as records:
        result = await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[hopeless, healthy], seed=[work_email()]
        ).run()

    assert result.status is SessionStatus.COMPLETED  # no wedge
    assert result.operator_runs[OperatorId('hopeless')] == 2  # bounded by max_attempts
    runs = _operator_runs(await runtime.audit.replay(SID), OperatorId('hopeless'))
    assert [(run.outcome, run.attempt) for run in runs] == [
        (OperatorOutcome.FAILED, 1),
        (OperatorOutcome.FAILED, 2),
    ]
    assert len((await runtime.store.snapshot(SID)).of_type(RiskDataPoint)) == 1  # the scheduler proceeded
    exhausted = [
        record
        for record in records
        if record['extra'].get('operator_id') == OperatorId('hopeless') and 'no retry remaining' in record['message']
    ]
    assert len(exhausted) == 1 and exhausted[0]['level'].name == 'WARNING'


async def test_quiescence_waits_for_an_armed_retry_before_aggregating(fake_clock: FakeClock) -> None:
    # When the failure is consumed, nothing is running and nothing else is due: the loop must wait
    # out the armed retry (via the injected clock) rather than declare quiescence and aggregate.
    runtime = build_in_memory_runtime(fake_clock)
    attempts = count(1)
    seen: dict[str, int] = {}

    def flaky(ctx: OperatorContext) -> list[RiskDataPoint]:  # noqa: ARG001
        if next(attempts) == 1:
            raise ValueError('transient blip')
        return [risk()]

    async def aggregate(ctx: OperatorContext) -> None:
        seen['risk_count'] = len(ctx.store.of_type(RiskDataPoint))

    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        produces={RiskDataPoint},
        emit_factory=flaky,
        retry=RetryPolicy(max_attempts=2, base_delay=5.0, jitter=0.0),
    )
    reporter = make_aggregator('rep', depends_on={RiskDataPoint}, on_aggregate=aggregate)
    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator, reporter], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert seen == {'risk_count': 1}  # aggregation only ran after the due retry produced its output
    assert fake_clock.monotonic() >= 5.0  # the loop genuinely waited out the backoff window


# --- run_with_retry: the per-attempt hook contract -----------------------------------


async def test_retry_failing_hook_on_a_successful_attempt_propagates_without_replay() -> None:
    # The hook runs OUTSIDE the operation's try/except and before the success return. A hook that
    # raises on the SUCCESS attempt (e.g. a per-attempt lease renew that finds the epoch fenced)
    # must propagate unchanged — not be swallowed, not be counted as an operation failure, and above
    # all not replay an already-successful operation (which would double-apply non-idempotent effects).
    operation_calls = count(1)

    async def succeeds_once() -> None:
        next(operation_calls)  # records the call; the operation itself never fails

    async def hook_fails_on_success(_attempt: int, error: Exception | None) -> None:  # noqa: ARG001
        if error is None:
            raise StaleEpochError('lease fenced on the success attempt')

    with pytest.raises(StaleEpochError):
        await run_with_retry(
            succeeds_once,
            policy=RetryPolicy(max_attempts=3, base_delay=0.0),
            seed=1,
            sleep=_no_sleep,
            on_attempt=hook_fails_on_success,
        )
    # The operation ran exactly once — a swallowed hook error would have replayed the success path.
    assert next(operation_calls) == 2  # one real call (count started at 1, advanced once)


async def test_retry_failing_hook_does_not_dead_letter() -> None:
    # A hook failure is the caller's concern, distinct from operation failure: it must not be
    # mistaken for an exhausted-retry dead-letter.
    async def always_succeeds() -> None:
        return None

    async def hook_always_raises(_attempt: int, _error: Exception | None) -> None:  # noqa: ARG001
        raise StaleEpochError('fenced')

    with pytest.raises(StaleEpochError):  # the hook's error, not AggregatorDeadLetteredError
        await run_with_retry(
            always_succeeds,
            policy=RetryPolicy(max_attempts=2, base_delay=0.0),
            seed=1,
            sleep=_no_sleep,
            on_attempt=hook_always_raises,
        )


# --- RetryPolicy.__post_init__: fail-fast validation ---------------------------------


@pytest.mark.parametrize(
    ('kwargs', 'field'),
    [
        ({'max_attempts': 0}, 'max_attempts'),
        ({'max_attempts': -1}, 'max_attempts'),
        ({'base_delay': -0.1}, 'base_delay'),
        ({'base_delay': -1.0}, 'base_delay'),
        ({'jitter': 1.5}, 'jitter'),
        ({'jitter': -0.1}, 'jitter'),
        ({'max_delay': -1.0}, 'max_delay'),
    ],
)
def test_retry_policy_rejects_misconfiguration(kwargs: dict[str, float], field: str) -> None:
    # A misconfigured policy must fail fast at construction rather than dead-lettering immediately
    # (max_attempts < 1 makes the loop run zero times) or producing a negative/degenerate schedule.
    with pytest.raises(ValueError, match=field):  # the message names the offending field
        RetryPolicy(**kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    'kwargs',
    [
        {'max_attempts': 1},  # the single-attempt boundary is valid
        {'base_delay': 0.0},  # an all-zero schedule is valid
        {'jitter': 0.0},  # un-jittered is valid
        {'jitter': 1.0},  # full jitter is the inclusive upper bound
    ],
)
def test_retry_policy_accepts_boundary_values(kwargs: dict[str, float]) -> None:
    RetryPolicy(**kwargs)  # type: ignore[arg-type]  # constructs without raising


# --- backoff_delays / run_with_retry: boundary schedules -----------------------------


def test_backoff_unjittered_is_exact_exponential() -> None:
    # jitter=0.0 must yield exactly the un-jittered base * 2**n schedule (no random perturbation).
    policy = RetryPolicy(max_attempts=4, base_delay=0.05, jitter=0.0)
    assert backoff_delays(policy, seed=1) == [0.05 * 2**n for n in range(4)]


def test_backoff_zero_base_is_all_zero_regardless_of_jitter() -> None:
    # base_delay=0.0 must yield all zeros even with jitter armed (0 * anything == 0).
    policy = RetryPolicy(max_attempts=5, base_delay=0.0, jitter=0.5)
    assert backoff_delays(policy, seed=1) == [0.0] * policy.max_attempts


async def test_single_attempt_dead_letters_on_first_failure_without_sleeping() -> None:
    # max_attempts=1: the `attempt < max_attempts - 1` guard is `0 < 0` == False, so a failing
    # operation dead-letters on the FIRST failure WITHOUT ever sleeping the backoff.
    slept: list[float] = []

    async def spy_sleep(delay: float) -> None:
        slept.append(delay)

    async def always_fails() -> None:
        raise ValueError('boom')

    with pytest.raises(AggregatorDeadLetteredError):
        await run_with_retry(always_fails, policy=RetryPolicy(max_attempts=1), seed=1, sleep=spy_sleep)
    assert slept == []  # no spurious sleep at the single-attempt boundary


# --- orchestrator interplay: retry x new-data, retry x cycle-breaker, retry x timeout -


async def test_armed_retry_relaunches_once_even_as_new_data_arrives(fake_clock: FakeClock) -> None:
    # A rerun_on_new_data operator fails attempt 1 and arms a retry. While the backoff window is
    # armed, a peer merges a new IpDataPoint it depends on. When the window comes due the operator
    # must relaunch EXACTLY once via the armed-retry path — the rerun/debounce path stands aside —
    # and the keyed-merge collapses the repeated emission to a single identity (no racing double).
    runtime = build_in_memory_runtime(fake_clock)
    attempts = count(1)

    def flaky(ctx: OperatorContext) -> Iterator[DataPointEmission]:  # noqa: ARG001
        yield RiskDataPoint.emit(0.5)  # emitted every attempt; keyed-merge makes the relaunch idempotent
        if next(attempts) == 1:
            raise ValueError('transient blip')

    # A peer turns the seed email into a fresh Ip (new relevant data) for the flaky operator.
    peer = make_operator('peer', depends_on={EmailDataPoint}, produces={IpDataPoint}, emits=[ip('203.0.113.9')])
    operator = make_operator(
        'flaky',
        depends_on={IpDataPoint},
        produces={RiskDataPoint},
        emit_factory=flaky,
        rerun_on_new_data=True,
        debounce=timedelta(0),
        retry=RetryPolicy(max_attempts=2, base_delay=5.0, jitter=0.0),  # deterministic armed window
    )
    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[peer, operator], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert result.operator_runs[OperatorId('flaky')] == 2  # exactly one relaunch, not a second racing one
    runs = _operator_runs(await runtime.audit.replay(SID), OperatorId('flaky'))
    assert [run.outcome for run in runs] == [OperatorOutcome.FAILED, OperatorOutcome.SUCCEEDED]
    assert len((await runtime.store.snapshot(SID)).of_type(RiskDataPoint)) == 1  # de-duplicated identity


async def test_tripped_breaker_makes_an_armed_retry_terminal_on_a_cycle(fake_clock: FakeClock) -> None:
    # A self-cycle operator with BOTH a retry policy (max_attempts > max_cycles) and a persistent
    # failure: its retried runs consume breaker budget; once the breaker trips (max_cycles), the
    # retry must become terminal even with attempts remaining — otherwise it ping-pongs forever.
    runtime = build_in_memory_runtime(fake_clock)

    def emit_then_fail(ctx: OperatorContext) -> Iterator[DataPointEmission]:  # noqa: ARG001
        yield IpDataPoint.emit('203.0.113.1')
        raise ValueError('persistent failure')

    self_cycle = make_operator(
        'cyclic',
        depends_on={IpDataPoint},
        produces={IpDataPoint},
        rerun_on_new_data=True,
        max_cycles=2,
        emit_factory=emit_then_fail,
        retry=RetryPolicy(max_attempts=5, base_delay=0.0),  # far more attempts than max_cycles
    )
    with capture_logs() as records:
        result = await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[self_cycle], seed=[ip('seed')]
        ).run()

    assert result.status is SessionStatus.COMPLETED  # bounded, not looping forever
    assert result.operator_runs[OperatorId('cyclic')] <= 2  # bounded by max_cycles, not max_attempts
    terminal = [
        record
        for record in records
        if record['extra'].get('operator_id') == OperatorId('cyclic') and 'no retry remaining' in record['message']
    ]
    assert terminal and terminal[-1]['level'].name == 'WARNING'  # logged terminal, not retry-scheduled


async def test_a_timed_out_run_is_retried(fake_clock: FakeClock) -> None:
    # A per-operator timeout that fires on attempt 1 must be treated exactly like an exception
    # failure: asyncio.wait_for raises TimeoutError, the fault boundary records it as a FAILED
    # attempt, and that arms a retry. Attempt 2 (fast this time) succeeds and persists its emission.
    # The sleep here is a REAL asyncio.sleep so the REAL wait_for timeout actually fires.
    runtime = build_in_memory_runtime(fake_clock)
    attempts = count(1)

    async def slow_then_fast(ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG001
        yield RiskDataPoint.emit(0.7)
        if next(attempts) == 1:
            await asyncio.sleep(0.5)  # blows the 0.02s policy timeout on the first attempt only

    class _Timed(Operator):
        operator_id = OperatorId('timed')
        policy = OperatorPolicy(
            rerun_on_new_data=False,
            timeout=timedelta(seconds=0.02),
            retry=RetryPolicy(max_attempts=2, base_delay=0.0),
        )
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            return slow_then_fast(ctx)

    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[_Timed], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert result.operator_runs[OperatorId('timed')] == 2
    runs = _operator_runs(await runtime.audit.replay(SID), OperatorId('timed'))
    assert [(run.outcome, run.attempt) for run in runs] == [
        (OperatorOutcome.FAILED, 1),
        (OperatorOutcome.SUCCEEDED, 2),
    ]
    assert len((await runtime.store.snapshot(SID)).of_type(RiskDataPoint)) == 1  # the recovering emission persisted
    assert await runtime.store.get_retry_state(SID, OperatorId('timed')) == _CLEARED  # the success cleared the count


# --- dead-lettered aggregator that wrote durable output: resume must re-drive idempotently --


async def test_dead_lettered_upsert_survives_then_resume_redrives_idempotently(fake_clock: FakeClock) -> None:
    # An aggregator upserts a durable doc on each attempt, then raises; retries exhaust → dead-letter.
    # mark_contribution runs only on a fully successful run, so the dead-lettered aggregator is NOT
    # marked — and its durable write survives the dead-letter. On resume it is re-launched (still
    # unmarked) and, because upsert re-reads the OCC version each attempt, the re-drive is idempotent:
    # the final document is correct, not double-counted or conflicting.
    runtime = build_in_memory_runtime(fake_clock)
    scorer = make_operator('s', depends_on={EmailDataPoint}, produces={RiskDataPoint}, emits=[risk()])
    # The same aggregator identity must be re-driven across both runs (the contribution marker keys on
    # it), so one class is reused; a counter makes session 1's attempts raise and session 2's succeed.
    raise_until = count(1)

    async def upsert_then_maybe_boom(ctx: OperatorContext) -> None:
        assert ctx.aggregation is not None
        # OCC upsert re-reads the current version each attempt, so re-running over a surviving doc cannot
        # double-count or conflict — the value is recomputed from the (unchanged) store snapshot.
        await ctx.aggregation.upsert('reports', 'x', {'risk_count': len(ctx.store.of_type(RiskDataPoint))})
        if next(raise_until) <= 2:  # session 1's two attempts raise → dead-letter; session 2 succeeds
            raise ValueError('boom after the durable write')

    aggregator = make_aggregator('agg', depends_on={RiskDataPoint}, on_aggregate=upsert_then_maybe_boom)
    first = await Orchestrator(
        session_id=SID,
        namespace_id=NAMESPACE,
        runtime=runtime,
        operators=[scorer, aggregator],
        seed=[work_email()],
        retry_policy=RetryPolicy(max_attempts=2, base_delay=0.0),
    ).run()

    assert first.status is SessionStatus.COMPLETED
    assert {dead.operator_id for dead in first.dead_letters} == {OperatorId('agg')}
    assert not await runtime.durable.is_contribution_marked(SID, OperatorId('agg'))  # never marked
    survived = await runtime.durable.read('reports', 'x')
    assert survived is not None and survived.document == {'risk_count': 1}  # the durable write survived

    # Resume: the same (now unmarked) aggregator re-runs (not skipped); its OCC upsert re-reads the
    # surviving version — no version conflict — leaving the document correct.
    second = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[scorer, aggregator], seed=[work_email()]
    ).run()

    assert second.status is SessionStatus.COMPLETED
    assert not second.dead_letters  # the re-drive succeeded this time
    assert await runtime.durable.is_contribution_marked(SID, OperatorId('agg'))  # now marked
    final = await runtime.durable.read('reports', 'x')
    assert final is not None and final.document == {'risk_count': 1}  # idempotent: not double-counted


async def test_dead_lettered_add_to_set_resume_keeps_set_cardinality(fake_clock: FakeClock) -> None:
    # The add_to_set variant: each attempt adds the same set member then raises → dead-letter. Because
    # add_to_set is set-keyed (not an increment), the dead-lettered attempts plus the resume re-drive
    # must leave the set at exactly the intended cardinality, never a duplicated/double-counted value.
    runtime = build_in_memory_runtime(fake_clock)
    scorer = make_operator('s', depends_on={EmailDataPoint}, produces={RiskDataPoint}, emits=[risk()])
    raise_until = count(1)
    cardinality: dict[str, int] = {}

    async def add_then_maybe_boom(ctx: OperatorContext) -> None:
        assert ctx.aggregation is not None
        cardinality['size'] = await ctx.aggregation.add_to_set('profiles', 'profile', 'sessions', str(SID))
        if next(raise_until) <= 2:  # session 1's two attempts raise → dead-letter; session 2 succeeds
            raise ValueError('boom after the set-add')

    aggregator = make_aggregator('agg', depends_on={RiskDataPoint}, on_aggregate=add_then_maybe_boom)
    first = await Orchestrator(
        session_id=SID,
        namespace_id=NAMESPACE,
        runtime=runtime,
        operators=[scorer, aggregator],
        seed=[work_email()],
        retry_policy=RetryPolicy(max_attempts=2, base_delay=0.0),
    ).run()
    assert {dead.operator_id for dead in first.dead_letters} == {OperatorId('agg')}

    await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[scorer, aggregator], seed=[work_email()]
    ).run()
    assert cardinality == {'size': 1}  # exactly the intended single member despite retry + dead-letter + resume


# --- durable retry: attempts, the retry-later request, exhaustion, parks, takeovers -----


def _attempts_operator(
    operator_id: str, attempts: list[Attempt | None], *, fail_until: int, retry: RetryPolicy
) -> type[Operator]:
    """Records each run's attempt, raising until the ``fail_until``-th run."""

    def record(ctx: OperatorContext) -> Iterator[DataPointEmission]:
        attempts.append(ctx.attempt)
        if len(attempts) < fail_until:
            raise ValueError('transient blip')
        yield RiskDataPoint.emit(0.5)

    return make_operator(
        operator_id, depends_on={EmailDataPoint}, produces={RiskDataPoint}, emit_factory=record, retry=retry
    )


def _exhausting_operator(hook_calls: list[int]) -> type[Operator]:
    """Fails every run of a two-attempt budget; its exhaustion hook emits the terminal risk."""

    class _Exhausting(Operator):
        operator_id = OperatorId('exhausting')
        policy = OperatorPolicy(rerun_on_new_data=False, retry=RetryPolicy(max_attempts=2, base_delay=0.0))
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            raise ValueError('persistent failure')
            yield

        async def on_exhausted(self, context: OperatorContext) -> AsyncIterator[DataPointEmission]:
            assert context.attempt is not None
            hook_calls.append(context.attempt.number)
            yield RiskDataPoint.emit(0.99)

    return _Exhausting


def _parking_flow(*operators: type[Operator], park_after: float) -> FlowDefinition:
    """Waits for a risk, parking after ``park_after`` idle seconds."""
    return FlowDefinition(
        name='retry-flow',
        operators=operators,
        completes_when=RiskDataPoint,
        park_after=park_after,
        session_deadline=timedelta(days=1).total_seconds(),
    )


def _runner(manager: SessionOrchestrationManager, clock: FakeClock, flow: FlowDefinition) -> MaintenanceRunner:
    return MaintenanceRunner(manager, lambda _session_id: flow, clock=clock, rng=random.Random(7))


async def _settle() -> None:
    """Wait out the session drives a timer pass started in the background."""
    async with asyncio.timeout(_GUARD_SECONDS):
        await asyncio.gather(*(asyncio.all_tasks() - {asyncio.current_task()}))


async def test_the_attempt_number_and_is_last_reach_the_run(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []
    plain: list[Attempt | None] = []
    operator = _attempts_operator('flaky', attempts, fail_until=3, retry=RetryPolicy(max_attempts=3, base_delay=0.0))

    def record_plain(ctx: OperatorContext) -> list[DataPointEmission]:
        plain.append(ctx.attempt)
        return []

    no_retry = make_operator('plain', depends_on={EmailDataPoint}, emit_factory=record_plain)
    await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator, no_retry], seed=[work_email()]
    ).run()

    assert attempts == [Attempt(1, is_last=False), Attempt(2, is_last=False), Attempt(3, is_last=True)]
    assert plain == [None]  # an operator with no retry policy has no attempt


async def test_retry_later_counts_an_attempt_without_an_error_log(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []

    def poll(ctx: OperatorContext) -> Iterator[DataPointEmission]:
        attempts.append(ctx.attempt)
        if len(attempts) == 1:
            raise RetryLater
        yield RiskDataPoint.emit(0.5)

    operator = make_operator(
        'poller',
        depends_on={EmailDataPoint},
        produces={RiskDataPoint},
        emit_factory=poll,
        retry=RetryPolicy(max_attempts=3, base_delay=0.0),
    )
    with capture_logs(level='INFO') as records:
        result = await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
        ).run()

    assert result.status is SessionStatus.COMPLETED
    assert [attempt.number for attempt in attempts if attempt is not None] == [1, 2]  # the request spent attempt 1
    own = [record for record in records if record['extra'].get('operator_id') == OperatorId('poller')]
    assert [record['level'].name for record in own] == ['INFO']
    assert own[0]['exception'] is None


async def test_retry_later_with_no_retry_policy_warns(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    impatient = make_operator('impatient', depends_on={EmailDataPoint}, raise_error=RetryLater())
    with capture_logs() as records:
        await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[impatient], seed=[work_email()]
        ).run()

    own = [record for record in records if record['extra'].get('operator_id') == OperatorId('impatient')]
    assert [record['level'].name for record in own] == ['WARNING']  # no budget can honour the request


async def test_a_retry_survives_a_park_and_a_resume_on_another_manager(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []
    run_times: list[float] = []

    def flaky(ctx: OperatorContext) -> Iterator[DataPointEmission]:
        attempts.append(ctx.attempt)
        run_times.append(fake_clock.monotonic())
        if len(attempts) == 1:
            raise ValueError('transient blip')
        yield RiskDataPoint.emit(0.5)

    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        produces={RiskDataPoint},
        emit_factory=flaky,
        retry=RetryPolicy(max_attempts=3, base_delay=60.0, jitter=0.0),
    )
    # The backoff outlasts park_after, so the session parks with a relaunch owed.
    flow = _parking_flow(operator, park_after=5.0)
    started_at = fake_clock.now()
    parked = await SessionOrchestrationManager(runtime).start_session(
        session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()]
    )
    owed = await runtime.store.get_retry_state(SID, OperatorId('flaky'))

    fake_clock.advance(60.0)
    other_manager = SessionOrchestrationManager(runtime)
    claimed = await _runner(other_manager, fake_clock, flow).run_timer_pass(fake_clock.now())
    await _settle()

    assert parked.status is SessionStatus.PARKED
    assert owed == RetryState(1, started_at + timedelta(seconds=60), in_flight=False, is_exhausted=False, generation=1)
    assert claimed == 1
    assert await runtime.lock.is_complete(SID)
    assert [attempt.number for attempt in attempts if attempt is not None] == [1, 2]  # the count continued
    assert run_times[1] - run_times[0] >= 60.0  # the relaunch waited out the backoff
    assert await runtime.timers.claim_due(fake_clock.now() + timedelta(days=1), 10, timedelta(seconds=30)) == []
    assert await runtime.store.get_retry_state(SID, OperatorId('flaky')) == _CLEARED


async def test_a_resume_that_dies_before_its_relaunch_leaves_the_timer_armed(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        raise_error=ValueError('transient blip'),
        retry=RetryPolicy(max_attempts=3, base_delay=60.0, jitter=0.0),
    )
    flow = _parking_flow(operator, park_after=5.0)
    await SessionOrchestrationManager(runtime).start_session(
        session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()]
    )
    fake_clock.advance(60.0)
    # A timer pass claims the due timer, appends its RetryDue and removes it.
    (fired,) = await runtime.timers.claim_due(fake_clock.now(), 10, timedelta(seconds=30))
    await runtime.inbox.append_if_exists(SID, fired.data_point, namespace_id=NAMESPACE)
    await runtime.timers.remove(fired)

    async def crash_on_ack(*args: Any, **kwargs: Any) -> None:  # noqa: ARG001  # stands in for any ack
        raise _PodCrash

    monkeypatch.setattr(runtime.inbox, 'ack', crash_on_ack)
    with pytest.raises(_PodCrash):
        await Orchestrator(session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator]).run()

    rearmed = await runtime.timers.claim_due(fake_clock.now(), 10, timedelta(seconds=30))
    assert [timer.key for timer in rearmed] == ['retry:flaky']  # the next timer pass still wakes the session


async def test_on_exhausted_runs_once_and_its_emission_merges(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hook_calls: list[int] = []
    operator = _exhausting_operator(hook_calls)

    first = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()
    # A crash after the mark committed but before the state was cleared leaves the budget stored as spent.
    exhausted = RetryState(2, None, in_flight=False, is_exhausted=True, generation=1)
    await runtime.store.set_retry_state(SID, OperatorId('exhausting'), exhausted, epoch=first.epoch)
    resumed = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()

    assert first.status is SessionStatus.COMPLETED and resumed.status is SessionStatus.COMPLETED
    assert hook_calls == [2]  # once, with the attempt that spent the budget: the committed mark held the resume
    assert [risk.value for risk in (await runtime.store.snapshot(SID)).of_type(RiskDataPoint)] == [0.99]
    assert await runtime.store.get_retry_state(SID, OperatorId('exhausting')) == _CLEARED
    assert await runtime.store.get_effect_state(SID, 'exhausted:exhausting:1') == 'committed'


class _PodCrash(BaseException):
    """A pod dying mid-run: no handler of the engine's catches it."""


async def test_a_crash_between_exhausted_and_the_hook_reruns_the_hook(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hook_calls: list[int] = []
    operator = _exhausting_operator(hook_calls)
    claim_effect = runtime.store.claim_effect

    async def crash_on_the_exhaustion_mark(session_id: SessionId, effect_key: str, **kwargs: Any) -> EffectClaim:
        if effect_key.startswith('exhausted:'):
            raise _PodCrash
        return await claim_effect(session_id, effect_key, **kwargs)

    monkeypatch.setattr(runtime.store, 'claim_effect', crash_on_the_exhaustion_mark)
    with pytest.raises(_PodCrash):
        await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
        ).run()
    stored = await runtime.store.get_retry_state(SID, OperatorId('exhausting'))
    monkeypatch.setattr(runtime.store, 'claim_effect', claim_effect)

    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()

    assert stored == RetryState(2, relaunch_at=None, in_flight=False, is_exhausted=True, generation=1)
    assert result.status is SessionStatus.COMPLETED
    assert hook_calls == [2]
    assert [risk.value for risk in (await runtime.store.snapshot(SID)).of_type(RiskDataPoint)] == [0.99]
    assert await runtime.store.get_retry_state(SID, OperatorId('exhausting')) == _CLEARED


async def test_a_crash_after_the_hook_merged_but_before_its_mark_committed_reruns_it_once(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hook_calls: list[int] = []
    operator = _exhausting_operator(hook_calls)
    commit_effect = runtime.store.commit_effect

    async def crash_on_the_exhaustion_commit(session_id: SessionId, effect_key: str, **kwargs: Any) -> None:
        if effect_key.startswith('exhausted:'):
            raise _PodCrash
        await commit_effect(session_id, effect_key, **kwargs)

    monkeypatch.setattr(runtime.store, 'commit_effect', crash_on_the_exhaustion_commit)
    with pytest.raises(_PodCrash):
        await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
        ).run()
    monkeypatch.setattr(runtime.store, 'commit_effect', commit_effect)

    await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[work_email()]
    ).run()

    assert hook_calls == [2, 2]  # the stale pending mark was reclaimed and the hook ran again, once
    assert [risk.value for risk in (await runtime.store.snapshot(SID)).of_type(RiskDataPoint)] == [0.99]
    assert await runtime.store.get_effect_state(SID, 'exhausted:exhausting:1') == 'committed'
    assert await runtime.store.get_retry_state(SID, OperatorId('exhausting')) == _CLEARED


async def test_each_spent_budget_calls_the_hook(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hook_calls: list[int] = []

    class _Failing(Operator):
        operator_id = OperatorId('failing')
        policy = OperatorPolicy(
            rerun_on_new_data=True, debounce=timedelta(0), retry=RetryPolicy(max_attempts=1, base_delay=0.0)
        )
        depends_on = frozenset({IpDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            raise ValueError('persistent failure')
            yield

        async def on_exhausted(self, context: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            hook_calls.append(len(hook_calls) + 1)
            yield RiskDataPoint.emit(0.9 + len(hook_calls) / 100)

    for seed in (ip('203.0.113.1'), ip('203.0.113.2')):  # the second address starts a second sequence
        await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[_Failing], seed=[seed]
        ).run()

    assert hook_calls == [1, 2]
    for generation in (1, 2):
        assert await runtime.store.get_effect_state(SID, f'exhausted:failing:{generation}') == 'committed'


async def test_a_hook_that_raises_is_retried_on_the_backoff_before_the_session_completes(
    fake_clock: FakeClock,
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    hook_times: list[float] = []

    class _Exhausting(Operator):
        operator_id = OperatorId('exhausting')
        policy = OperatorPolicy(rerun_on_new_data=False, retry=RetryPolicy(max_attempts=2, base_delay=3.0, jitter=0.0))
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            raise ValueError('persistent failure')
            yield

        async def on_exhausted(self, context: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            hook_times.append(fake_clock.monotonic())
            if len(hook_times) == 1:
                raise ValueError('hook blip')
            yield RiskDataPoint.emit(0.99)

    result = await Orchestrator(
        session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[_Exhausting], seed=[work_email()]
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert len(hook_times) == 2 and hook_times[1] - hook_times[0] >= 3.0  # called again on the backoff
    assert [risk.value for risk in (await runtime.store.snapshot(SID)).of_type(RiskDataPoint)] == [0.99]
    assert await runtime.store.get_retry_state(SID, OperatorId('exhausting')) == RetryState(
        0, None, in_flight=False, is_exhausted=False, generation=1
    )


async def test_new_data_while_the_hook_is_owed_starts_no_fresh_sequence(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    events: list[str] = []
    attempts: list[Attempt | None] = []

    class _Flaky(Operator):
        operator_id = OperatorId('flaky')
        policy = OperatorPolicy(
            rerun_on_new_data=True, debounce=timedelta(0), retry=RetryPolicy(max_attempts=1, base_delay=0.0)
        )
        depends_on = frozenset({IpDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            events.append('run')
            attempts.append(ctx.attempt)
            if len(attempts) == 1:
                raise ValueError('boom')
            yield RiskDataPoint.emit(0.1)

        async def on_exhausted(self, context: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            events.append('hook')
            if events.count('hook') == 1:
                raise ValueError('hook blip')
            yield RiskDataPoint.emit(0.99)

    # Brings the new address that makes the flaky operator rerun-eligible while its hook is owed.
    late = make_operator('late', depends_on={EmailDataPoint}, produces={IpDataPoint}, emits=[ip('203.0.113.2')])
    result = await Orchestrator(
        session_id=SID,
        namespace_id=NAMESPACE,
        runtime=runtime,
        operators=[_Flaky, late],
        seed=[ip('203.0.113.1'), work_email()],
    ).run()

    assert result.status is SessionStatus.COMPLETED
    assert events == ['run', 'hook', 'hook', 'run']  # no run, and no fresh sequence, until the hook committed
    assert attempts[1] == Attempt(1, is_last=True)


async def test_a_run_whose_pod_died_spends_an_attempt(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []
    started = asyncio.Event()

    class _Hanging(Operator):
        operator_id = OperatorId('hanging')
        policy = OperatorPolicy(rerun_on_new_data=False, retry=RetryPolicy(max_attempts=3, base_delay=0.0))
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            attempts.append(ctx.attempt)
            if len(attempts) == 1:
                started.set()
                await asyncio.Event().wait()  # the pod dies here
            yield RiskDataPoint.emit(0.5)

    def orchestrator() -> Orchestrator:
        return Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[_Hanging], seed=[work_email()]
        )

    abandoned = asyncio.create_task(orchestrator().run())
    async with asyncio.timeout(_GUARD_SECONDS):
        await started.wait()
    fake_clock.advance(31.0)  # the dead pod's lease expires
    taken_over = await orchestrator().run()
    abandoned.cancel()
    await asyncio.gather(abandoned, return_exceptions=True)

    assert taken_over.status is SessionStatus.COMPLETED
    assert attempts == [Attempt(1, is_last=False), Attempt(2, is_last=False)]  # the dead run counted as attempt 1
    assert taken_over.operator_runs[OperatorId('hanging')] == 1
    assert await runtime.store.get_retry_state(SID, OperatorId('hanging')) == _CLEARED


async def test_a_run_its_own_orchestrator_stops_spends_no_attempt(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []
    started = asyncio.Event()

    class _Hanging(Operator):
        operator_id = OperatorId('hanging')
        policy = OperatorPolicy(rerun_on_new_data=False, retry=RetryPolicy(max_attempts=3, base_delay=0.0))
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:
            attempts.append(ctx.attempt)
            if len(attempts) == 1:
                started.set()
                await asyncio.Event().wait()  # in flight when the pod shuts down
            yield RiskDataPoint.emit(0.5)

    def orchestrator() -> Orchestrator:
        return Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[_Hanging], seed=[work_email()]
        )

    shut_down = asyncio.create_task(orchestrator().run())
    async with asyncio.timeout(_GUARD_SECONDS):
        await started.wait()
    shut_down.cancel()
    await asyncio.gather(shut_down, return_exceptions=True)
    stored = await runtime.store.get_retry_state(SID, OperatorId('hanging'))
    resumed = await orchestrator().run()

    assert stored is None  # the stop cleared the in-flight marker
    assert resumed.status is SessionStatus.COMPLETED
    assert attempts == [Attempt(1, is_last=False), Attempt(1, is_last=False)]


async def test_a_late_retry_due_after_an_in_memory_relaunch_runs_no_extra_attempt(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []

    def flaky(ctx: OperatorContext) -> Iterator[DataPointEmission]:
        attempts.append(ctx.attempt)
        if len(attempts) == 1:
            raise ValueError('transient blip')
        yield IpDataPoint.emit('203.0.113.9')  # not the risk the flow waits for, so the session parks

    operator = make_operator(
        'flaky',
        depends_on={EmailDataPoint},
        produces={IpDataPoint},
        emit_factory=flaky,
        retry=RetryPolicy(max_attempts=3, base_delay=10.0, jitter=0.0),
    )
    # park_after outlasts the backoff, so the live session relaunches from memory before it parks.
    flow = _parking_flow(operator, park_after=30.0)
    manager = SessionOrchestrationManager(runtime)
    parked = await manager.start_session(session_id=SID, namespace_id=NAMESPACE, flow=flow, seed=[work_email()])
    armed = await runtime.timers.claim_due(fake_clock.now() + timedelta(days=365), 10, timedelta(seconds=30))
    # The timer a pass claimed just before the relaunch cancelled it delivers its RetryDue late.
    late = RetryDue.emit(RetryDueValue(operator_id=OperatorId('flaky'), attempt=1)).finalize(
        retrieved_by=OperatorId('flaky'), at=fake_clock.now()
    )
    redriven = await manager.deliver(session_id=SID, namespace_id=NAMESPACE, data_point=late, flow=flow)

    assert parked.status is SessionStatus.PARKED
    assert armed == []  # the relaunch cancelled its timer
    assert redriven is not None and redriven.status is SessionStatus.PARKED
    assert len(attempts) == 2  # the late RetryDue relaunched nothing
    assert not (await runtime.store.snapshot(SID)).of_type(RetryDue)  # consumed, never merged as session data
    assert await runtime.inbox.pending_count(SID) == 0


def test_the_backoff_is_capped_by_max_delay() -> None:
    unjittered = RetryPolicy(max_attempts=5, base_delay=1.0, jitter=0.0, max_delay=3.0)
    jittered = RetryPolicy(max_attempts=5, base_delay=1.0, jitter=0.2, max_delay=3.0)

    assert backoff_delays(unjittered, seed=1) == [1.0, 2.0, 3.0, 3.0, 3.0]
    # The cap applies before the jitter, so a capped delay still spreads around it.
    assert all(3.0 * 0.8 <= delay <= 3.0 * 1.2 for delay in backoff_delays(jittered, seed=1)[2:])


async def test_success_resets_the_count(fake_clock: FakeClock) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    attempts: list[Attempt | None] = []

    def flaky(ctx: OperatorContext) -> Iterator[DataPointEmission]:
        attempts.append(ctx.attempt)
        if len(attempts) == 1:
            raise ValueError('transient blip')
        yield RiskDataPoint.emit(0.5)

    operator = make_operator(
        'flaky',
        depends_on={IpDataPoint},
        produces={RiskDataPoint},
        emit_factory=flaky,
        rerun_on_new_data=True,
        debounce=timedelta(0),
        retry=RetryPolicy(max_attempts=3, base_delay=0.0),
    )
    for seed in (ip('203.0.113.1'), ip('203.0.113.2')):  # the second run's new address reruns it
        await Orchestrator(
            session_id=SID, namespace_id=NAMESPACE, runtime=runtime, operators=[operator], seed=[seed]
        ).run()

    assert [attempt.number for attempt in attempts if attempt is not None] == [1, 2, 1]


def _always_failing(retry: RetryPolicy) -> type[Operator]:
    """Fails every run, and its exhaustion hook fails too."""

    class _Failing(Operator):
        operator_id = OperatorId('failing')
        policy = OperatorPolicy(rerun_on_new_data=False, retry=retry)
        depends_on = frozenset({EmailDataPoint})
        produces = frozenset({RiskDataPoint})

        async def run(self, ctx: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            raise ValueError('persistent failure')
            yield

        async def on_exhausted(self, context: OperatorContext) -> AsyncIterator[DataPointEmission]:  # noqa: ARG002
            raise ValueError('hook down')
            yield

    return _Failing


@pytest.mark.parametrize(
    'retry',
    [
        pytest.param(RetryPolicy(max_attempts=1, base_delay=45.0, jitter=0.0), id='owed-hook-backoff'),
        pytest.param(RetryPolicy(max_attempts=3, base_delay=20.0, jitter=0.0), id='retry-backoff'),
    ],
)
async def test_the_lease_is_renewed_across_a_window_longer_than_it(
    fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch, retry: RetryPolicy
) -> None:
    runtime = build_in_memory_runtime(fake_clock)
    renewed_at: list[float] = []
    renew = runtime.lock.renew

    async def recording_renew(session_id: SessionId, *, epoch: Epoch) -> None:
        renewed_at.append(fake_clock.monotonic())
        await renew(session_id, epoch=epoch)

    monkeypatch.setattr(runtime.lock, 'renew', recording_renew)
    result = await Orchestrator(
        session_id=SID,
        namespace_id=NAMESPACE,
        runtime=runtime,
        operators=[_always_failing(retry)],
        seed=[work_email()],
        session_deadline=200.0,
    ).run()

    gaps = [later - earlier for earlier, later in zip([0.0, *renewed_at], renewed_at, strict=False)]
    assert result.status is SessionStatus.COMPLETED  # stopped by the deadline, not fenced by a lapsed lease
    assert fake_clock.monotonic() == 200.0
    assert max(gaps) <= 10.0  # renewed on the default cadence through every long window
