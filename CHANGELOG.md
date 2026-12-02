# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). While the
version is below 1.0, minor releases may contain breaking changes; they will always be listed
under **Changed** with the migration.

## [Unreleased]

## [0.3.0]

Fixes for sessions that live for minutes to hours, across pods and deploys. It breaks backwards
compatibility with 0.2.0 where marked **Breaking**; no deployment ran sessions on 0.2.0, so there is
no migration path.

### Changed

- **Breaking: Redis state written by 0.2.0 is not carried over.** A dict or set value's identity
  now sorts by `repr`, which changes the Redis field name of some stored DataPoints, and the inbox's
  pending count is the stream length, no longer reduced by the `acked:` counter 0.2.0 kept. Start
  0.3.0 on a Redis with no 0.2.0 sessions in it.
- **Breaking: `start_session` on an existing session no longer starts another run.** A completed session is
  returned as it is (`COMPLETED`, its current epoch, no operator runs), a live one is returned as
  the new `SessionStatus.RUNNING` instead of raising `LockHeldError`, and a parked or orphaned one
  is resumed (without the seed, which it already holds). A session with no state is new, as before.
  A caller that relied on `LockHeldError`, or on re-running a completed session through
  `start_session`, checks the returned status instead, or calls `reopen` for a completed session.
- **The lease is renewed while operators run.** The gathering loop renewed only between passes, so
  an operator that outlived the lock TTL lost its session to another pod, which re-ran it while the
  first was still running. A renewal that finds a higher epoch still stops the run as `SUPERSEDED`.
  The lock TTL no longer has to exceed the longest `OperatorPolicy.timeout`, only `operation_timeout`.
- **Breaking: an inbox entry of a DataPoint type this process does not know is delivered as poison** and
  quarantined, instead of raising out of every pass of the session.
- The completion tail's per-step log is DEBUG, no longer INFO.
- **Breaking: the `Inbox` port requires `append_if_exists`**, an append that writes nothing when the
  session's inbox does not exist (timer delivery uses it so an expired session is never recreated). A
  third-party `Inbox` adapter implements it: `XADD ... NOMKSTREAM` on Redis.
- **Breaking: `OperatorContext` takes a `timers` field** (the session's bound `SessionTimers`). Code that
  builds a context itself, such as a unit test, passes one.
- **Redis TTL refreshes never shorten a key's expiry, and honour a per-session floor** (`keep:{session}`),
  which arming a timer raises past its due time. Keys the session creates or resets after the arm
  outlive the timer too. They use `PEXPIRE ... NX` and `GT`, which need Redis 7.0 or later. The Redis
  store, inbox and lock take the runtime's `clock`, to turn a timer's due time into a TTL. A timer that
  fires after `session_deadline` wakes a session with no budget left, so size the deadline to the timers.
- **Breaking: the `DataPointStore` port requires `get_retry_state` and `set_retry_state`**, epoch-fenced
  like the watermark (Redis: the `retry:{session}` hash, slid with the session's other keys). A
  third-party store adapter implements both.
- **An operator's retry survives a park, a takeover and a dead pod.** The attempt count and the owed
  relaunch are stored in the session (`RetryState`, `orcastork.ports`) instead of the orchestrator's
  memory, and a resume on any pod restores them. A failure, a timeout or `RetryLater` arms the relaunch
  both in memory and as a durable `retry:{operator_id}` timer carrying the internal `RetryDue` data
  point, which the orchestrator consumes off the inbox without merging and ignores once the stored state
  no longer owes that attempt. A backoff that outlasts `park_after` now parks a session waiting on
  `completes_when`, and the timer resumes it; an inbox wait no longer holds off input during a retry's
  backoff. Each run of a retry operator is marked in flight first: a later lease holder that finds the
  marker spends an attempt for it, while a stop the orchestrator makes itself (the session deadline, a
  shutdown) clears it without counting.
- **Breaking: `SessionLock.acquire` takes `namespace_id`, `release` takes `unindex` and
  `reset_resumes`**, and the `SessionLock` port requires `find_expired_running`, `record_resume` and
  `drop_running` (see orphan resume, below). A caller of `acquire` passes the session's namespace; a
  third-party lock adapter keeps the running index in its lease operations.

### Added

- **`build_redis_runtime`** (`orcastork.adapters.redis`): one client and one state TTL,
  wiring the store, inbox and lock, with no-op audit, archive and durable store ports.
- **`NullAuditSink`, `NullDataPointArchive`, `NullDurableStore`** (`orcastork.ports`).
- `UnhashableValueError`, `SessionStatus.RUNNING`, `DataPoint.identity`.
- **A re-drive for input no orchestrator processed.** `SessionOrchestrationManager.redrive_stalled` resumes
  the sessions holding unacked inbox entries that no live orchestrator owns, read oldest first from a
  pending-input index that `Inbox.append(..., namespace_id=...)` fills and the draining ack or
  quarantine empties (`Inbox.find_pending`, `Inbox.drop_pending`, `PendingSession`). It is the host's
  periodic backstop for an owner and a delivering pod that both died with input unread. `deliver`
  now indexes what it appends.
- **`append_input` and `drive`**, the two halves of `deliver`, so an ingress can answer once its
  input is durable and drive the session in the background.
- **`MaintenanceRunner`** (`orcastork.manager`), the host's periodic backstop. Every pod starts it with
  its manager and, on shutdown, awaits `stop()`, then `manager.close()`, then closes its clients. Its
  sweep pass, about once a minute, runs `redrive_stalled`, then an optional `SweepHook` the host passes, under a timeout. A pass takes a
  cluster-wide token first (`SessionLock.try_take_pass`), so it runs on one pod per interval. Waits are
  jittered, the first pass starts at a random offset, and a failed pass backs off before the next.
- **Durable timers.** A timer delivers a DataPoint to a session's inbox at a due time, keyed by
  `(session_id, key)` so arming it again moves it, and resumes the session if it is parked. Arm one
  from the host (`SessionOrchestrationManager.arm_timer`, `cancel_timer`) or from an operator
  (`OperatorContext.arm_timer`, `cancel_timer`, fenced by the run's epoch). Arming keeps the session's
  state, inbox and epoch counter until `timer_grace` (1 hour) past the due time, so a timer may fire
  after the state TTL. `MaintenanceRunner` runs a timer pass each `timer_interval` (1 s) in a loop of
  its own, through `deliver_due_timers`: no pass token, since each claim hides its timers from other
  pods for `timer_claim_ttl` (30 s); a full `timer_batch_size` batch runs the next pass at once. A
  timer of a completed session, or one with no state left, is dropped, never recreating it. New:
  the `TimerStore` port and `DueTimer` (`orcastork.ports`), `InMemoryTimerStore`, `RedisTimerStore`
  (wired by both runtime builders), `OrchestratorRuntime.timers`, `extend_ttl` on the `DataPointStore`,
  `Inbox` and `SessionLock` ports, `Inbox.append_if_exists` (an append that never recreates an expired
  inbox, used for timer delivery), `SessionTimers` and `InvalidTimerError`.
- **`RetryPolicy.max_delay`**, which caps `base_delay * 2**attempt` before the jitter.
- **`OperatorContext.attempt`** (`Attempt`: `number`, 1-based, and `is_last`), set for an operator whose
  policy declares `retry`.
- **`RetryLater`** (`orcastork.exceptions`): a run that raises it spends an attempt like a failure,
  logged at INFO rather than as an error.
- **`Operator.on_exhausted(context)`**, called once per spent retry budget; its emissions merge like
  a run's, and it yields nothing by default. The exhausted state is stored first, then the hook runs
  under the effect mark `exhausted:{operator_id}:{generation}` (`RetryState.generation` counts the
  operator's failure sequences), and the state is cleared once the mark commits: the hook runs once, or
  again after a crash, so its emission must be idempotent. Until it commits the operator neither runs
  nor starts a fresh sequence, and gathering does not end; a hook that raises is called again on the
  operator's retry backoff (at least 1 s apart), bounded by the session deadline.
- **Orphan resume.** The sweep pass now runs `SessionOrchestrationManager.resume_orphans` between
  `redrive_stalled` and the host hook, resuming the sessions whose pod died mid-run. The lock keeps a
  running index in its lease operations: `acquire` enters the session scored by its lease expiry,
  `renew` moves the score, and a parking `release(..., unindex=True)` and `mark_complete` remove it,
  each in the same atomic step and only for the epoch that entered it, so a superseded run never
  unindexes its successor (Redis: the `running_sessions` sorted set, scored on the server's clock, and
  the `running_session` hash). A run that raises or is cancelled, a pod shutdown included, frees its
  lease but stays indexed, so it is resumed too; a cancelled run's release resets its resume count,
  since a graceful stop is not a crash. The sweep reads the entries whose lease expired `orphan_grace`
  (one lease renewal interval, 10 s) ago (`SessionLock.find_expired_running`, `RunningSession` in
  `orcastork.ports`): a completed session, or one with no state left, leaves the index, a held one is
  left to its owner, and any other is counted and resumed. The count is a compare-and-increment
  against the entry the sweep read (`record_resume`), so two sweeps, or a newer run, never spend it
  twice. A session already resumed `max_resumes` (3) times is marked complete without a run, and
  logged at ERROR, so a session that kills every pod resuming it, or whose run always raises, stops:
  the host sees it complete without having ended its path. Parking or completing resets the count.
  Both are `MaintenanceRunner` settings.
- **`SessionOrchestrationManager.close`**, which cancels the runs the manager started in the background
  (timer drives and deferred rechecks) and waits for them to unwind, each releasing its lease. The host
  awaits it after `MaintenanceRunner.stop()` and before closing its clients, so no run is left on a
  closed client.

### Fixed

- **A run that raises before its first gather releases its lease with the original error**, not an
  `UnboundLocalError` from the release path.
- **A park rechecks the inbox before it releases the lease.** A delivery landing as the session
  parked waited for the delivering pod's in-memory recheck, and was stranded if that pod died. It is
  now gathered on the same epoch.
- **The Redis inbox stream is trimmed** as entries are applied or quarantined, and a stream created
  by a read expires with the session state. It used to grow by one entry per delivery, and a stream
  created by a read never expired.
- **A stored DataPoint of an unknown type is skipped with a warning** on every Redis store read
  (rehydrate, snapshot, change set) instead of failing the whole session, so a deploy that adds a
  type can be rolled back.
- Ported from `orcastork_lite`:
  - **The session deadline is hard for in-flight runs:** each run's timeout is clipped to the budget
    left, and completions already queued at the deadline are recorded rather than dropped.
  - **A DataPoint's identity is computed once**, at construction, and an unhashable value is refused
    there (`UnhashableValueError`), failing only the operator that emitted it. A set mixing types, and
    a pydantic-model value, get a stable identity.
  - **An armed retry is made terminal when its operator loses readiness,** instead of silently
    vanishing.
  - **Armed debounce and retry windows fire while other operators run,** instead of waiting for a
    quiet operator to emit or finish.

## [0.2.0]

### Added

- **`orcastork_lite`**, a second package in the same distribution: the scheduling core and the
  dependency injection of orcastork with everything else removed. Operators (`depends_on` /
  `uses` / `produces` / `requires` / `consumes`, `OperatorPolicy` with rerun, `rerun_on`, debounce,
  timeout, retry and `max_cycles`), lazily-activated capabilities, a `CapabilityCatalog` with
  per-namespace gating, and an `Orchestrator` that runs a session to quiescence in one process and
  returns its DataPoints, bounded by a `session_deadline`. Every change is published to a
  `SessionEventSink` (in-memory and Redis-stream adapters ship under `orcastork_lite.adapters`) so a
  consumer can follow a session while it runs. No durability, resumability, epochs, inbox, parking,
  aggregators, audit, archive or telemetry. The `orcastork-lite-graph` CLI (`orcastork_lite.tools`)
  validates the cycle policy and renders Mermaid from the classes a module exposes.

## [0.1.1]

First installable release.

### Fixed

- Nothing in the library changed from `0.1.0`. That version was published to PyPI and then
  deleted, which permanently retires its filenames — PyPI refuses to serve or accept
  `orcastork-0.1.0-*` ever again, so the version is unusable rather than merely absent. This
  release is the same code under a version number that can actually be installed.

## [0.1.0]

Withdrawn — published to PyPI and deleted, which burns the version permanently. Use `0.1.1`.
Its contents were:

### Added

- **Blackboard scheduling.** `Operator`s declare `depends_on` / `produces` / `requires` and
  run when their inputs exist, rather than in a fixed order. Quiescence — no operator having
  anything left to do — is what triggers the aggregation phase.
- **`DataPoint`s** as the unit of data: frozen, discriminated-union pydantic models whose
  identity excludes timestamps, so re-observing a value merges instead of duplicating.
- **`Capability`s** as injected action providers, activated lazily the moment they become
  available and resolved by a configurable preference order.
- **`Aggregator`s** as the sole writers of curated durable output — idempotent, OCC-guarded,
  and dead-lettered rather than lost on repeated failure.
- **Session resumability.** A fencing `Epoch` on every write path, so a crashed or parked
  session can be re-driven by another process and the superseded run stops cleanly.
- **`completes_when` and parking.** A declarative completion condition (`TypePresent` composed
  with `all_of` / `any_of`) lets a session wait for mid-session input, and release its process
  entirely once the wait goes idle past `park_after`.
- **`ctx.once`**, a claim/commit/revert guard for non-idempotent side effects that holds across
  reruns, retries and crash-resumes.
- **`FlowDefinition`** naming a flow once — operators, capabilities, completion condition,
  policies, tuning — with a fingerprint that detects flow drift on resume.
- **Ports and adapters.** Nine `typing.Protocol` ports with three adapter families: in-memory
  (no infrastructure), Redis (store, inbox, lock, cooldown gate, rate limiter) and MongoDB
  (durable store, DataPoint archive, audit sink). One conformance suite runs against all of
  them, so families are behaviourally interchangeable.
- **`DataPointArchive`**, a second durable write path that live-archives every non-ephemeral
  DataPoint off the hot path via a write-behind buffer, with PII sealed through an injected
  `ValueCipher`.
- **Operational tooling.** `replay_session` reconstructs a session from its audit trail,
  `describe_session` reports why a live session is stuck, and the `orcastork-graph` console
  script validates the dependency graph at deploy time and renders it as Mermaid.
- **Built-in OpenTelemetry**, instrumented against the API only so it no-ops until a
  deployment wires an SDK, plus a loguru-to-OTel log bridge.
- **Injected `Clock`** throughout, which is what makes the test suite deterministic and fast.

[Unreleased]: https://github.com/Imper-ai/orcastork/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/Imper-ai/orcastork/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Imper-ai/orcastork/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/Imper-ai/orcastork/releases/tag/v0.1.1
[0.1.0]: https://github.com/Imper-ai/orcastork/releases/tag/v0.1.0
