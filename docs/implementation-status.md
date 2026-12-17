# Implementation requirement inventory

Use this inventory to find current source and test evidence for the
[delivery roadmap](0003-implementation-plan.md). `Present` identifies
implementation and relevant test coverage. `Partial` identifies a named gap,
`Missing` marks absent implementation, and `Application gate` identifies
rollout work owned by the consuming application. See the
[completion audit](decisions/delivery.md#decision-0110) for executed verification.

Source and test references use the crate suffixes `core`, `postgres`,
`runtime`, `management`, and `cache`. Source files are under each crate's
`src/` and integration test binaries under `tests/`. See the
[module map](../.github/agent-guides/implementation.md#module-organization)
for domain directories.

## Required invariants

| ID | Requirement | Current evidence and remaining verification |
| --- | --- | --- |
| N1 | Shared durable queue, credit, rate and lease state | PostgreSQL owns admission, ring, claim and attempt-start state. `admission_retry_postgres` checks accounting across aborted transactions. `admission_postgres` checks that expiry behind a queue lock releases capacity, partition and queue locks before returning. `durable_dispatch_postgres` races admission against final completion and checks exact FIFO and capacity state. |
| N2 | One active fenced strict coordinator | `coordinator_postgres` checks renewal, generation changes when a lease expires during acquisition and immediate lock release after refused acquisition or renewal. Runtime `concurrent_resilience_postgres` verifies that takeover fences old dispatch authority while workers continue. Applications own deployment churn acceptance under 0109. |
| N3 | Per-user/provider FIFO | `claim_postgres` checks preparation and claim against earlier pending and leased jobs under head drift. `ring_postgres` verifies progress past locked leases and rate-blocked retries, and immediate lock release on head mismatch. A partial unique index prevents a second lease after queue repair. `completion_postgres` checks that a displaced handoff cannot start or recover discarded credit after an earlier head leaves. `schema_postgres` exercises [upgrade checks and recovery](operations/recover-workers.md#duplicate-fifo-leases-before-upgrade) with concurrent migrations, schema isolation, missing tables and indexes, duplicate leases, a skipped head and displacement backfill under an existing constraint. `completion_postgres` checks the minimum count for a third, displaced lease through refusal, bounded repair and subsequent completion or immediate cancellation. Runtime pool and durable-dispatch tests check FIFO state through claims, completion, retry and recovery. |
| N4 | Current coordinator/job tokens authorize mutations | `claim_postgres`, `attempt_start_postgres` and `completion_postgres` cover stale candidates, late starts, renewal and outcome replay. After a retry succeeds, only the successful attempt can replay its receipt. `completion_postgres` probes lock release after stale starts, declines and inconsistent lease transitions. `worker_retry_postgres` checks immediate lock release after unchanged renewal and skips locked retries on stale renewal. `claim_worker` checks prompt fenced decline of displaced handoffs before and after the earlier head leaves, blocked starts and exhausted retries without handler calls, and timeout replay without a second call. |
| N5 | Shared provider/user rate ceilings | Preparation checks the scoped slot before locking the head and rechecks after lock waits. Claim rechecks eligibility and attempt start charges both slots atomically. `dispatch_retry_postgres` and `durable_dispatch_postgres` exercise competing providers. Audited user-rate changes have independent HTTP and live workflows (0102). |
| N6 | Weights cannot bypass rate/concurrency ceilings | Core credit tests and the independent oracle in `durable_dispatch_postgres` compare weighted selection across costs and scan budgets. `claim_capacity_postgres` and `attempt_start_postgres` exercise separate reservation and rate gates. Representative share measurement is deferred under 0094. |
| N7 | Terminal state, counters, head and outbox commit together | `terminal_recovery_retry_postgres` checks atomic release and publication intent through aborted transactions. `concurrent_resilience_postgres` verifies replay after a lost completion response without rerunning the handler. |
| N8 | Cache/process/transport are not authority | PostgreSQL remains authoritative. `cache_postgres` verifies that stale hints cannot bypass holds, FIFO, fences or attempt start. `memory`, `redis_store` and `redis_layers` cover eviction, operation timeouts, expiry and fallback. Cached advice implements no authoritative port. |

### Crate correctness review on 2026-12-17

- `admission_postgres`, `coordinator_postgres`, `claim_postgres` and
  `attempt_start_postgres` delay successful row writes through their
  deadlines. They verify rollback or acquisition of a fresh fence.
  `control_locks_postgres` checks immediate lock release after refused
  and unchanged controls with SQLx pool cleanup paused.
- The FIFO tests cover impossible counts, unallocated successors, drift
  between claim and attempt start, and preserving the final lifecycle
  version for terminal settlement. Schema and audit tests cover missing
  triggers, dropped checks and the timestamp decoder's boundaries.
- Runtime and cache tests cover delayed polls, shutdown before hint I/O,
  malformed labels and both Redis promotion limits with a fixed local
  clock. HTTP tests cover opaque identifiers, authorized response scope,
  page limits, cursor progress and inconsistent health observations.

Workspace nextest passed 764 default-feature and 786 all-feature tests,
including ignored functional suites using disposable PostgreSQL 17 and
Redis. Each configuration ran in two sequential batches. Formatting,
workspace and standalone library checks, Clippy, eight doctests and
OpenAPI verification passed. The nine `wake_hints` tests passed 100
consecutive runs in each configuration. The tracing-only test also passed.
`retention_load_postgres` and `dispatch_load_postgres` remain deferred under
[0094](decisions/delivery.md#decision-0094).

### Worker resilience and queue correctness on 2026-12-17

Under [0118](decisions/runtime.md#decision-0118), `wake_hints` verifies
that a lane declines a claim returned during shutdown and waits for the
retry delay after an unavailable attempt start. `partition_runner` verifies
that a sibling FIFO progresses after an unavailable completion, while a
permanent error still drains the pool. Both paths run with and without
wake hints. Applications supervise recovery and HTTP shutdown independently.

- `claim_postgres`, `completion_postgres` and `retry_wake_postgres` cover
  inconsistent counts, displaced leases and a stored head that skips an
  earlier active job.
- `handoff_retry_postgres` delays each recovery audit past the business
  deadline and verifies rollback followed by terminal leased expiry.
  `attempt_start_postgres` checks renewal at the signed microsecond limit.
- `schema_postgres` checks all nine required tables against migration
  history and verifies an upgrade from before reporting tables existed.
- `codec` and `redis_layers` reject positional records and verify source
  fallback on malformed Redis data.

Across workspace runs and targeted reruns, all 741 default-feature and
763 all-feature functional tests passed with disposable PostgreSQL 17
and Redis fixtures where required. Two cache tests and one admission
reconnect test failed during overlapping runs and passed in isolation
with unchanged timeouts. Eleven PostgreSQL regressions also passed with
a fresh `WDRR_TEST_DATABASE_URL` per test. The nine `wake_hints` tests
passed 100 consecutive runs in each configuration. Formatting, workspace
and standalone library checks, Clippy, eight doctests and OpenAPI verification
passed. Both configurations excluded `retention_load_postgres` and
`dispatch_load_postgres` under [0094](decisions/delivery.md#decision-0094).

### Functional verification on 2026-12-17

The five-crate correctness review covered N1–N8 above. Workspace nextest
passed 731 tests with default features and 753 with all features, including
ignored functional tests with disposable PostgreSQL 17 databases and Redis.
Each configuration ran in two nonoverlapping batches. The default batches
covered 366 and 365 tests. The all-features batches covered 377 and 376.
Each batch used a fresh temporary cluster that was discarded before the
next batch to bound temporary storage.
Both configurations excluded `retention_load_postgres` and
`dispatch_load_postgres` under [0094](decisions/delivery.md#decision-0094).
All five ignored load entry points refused each database override before
setup. The queue hold test verified immediate lock release after a missing
queue or a repeated hold or release. The cancellation and individual
expiry tests paused pool cleanup and immediately locked capacity,
partition, queue and job rows after replays, refusals and errors.
`claim_postgres` checked both lease timestamps against the business
deadline with durations up to the signed microsecond limit. In 100 runs
of the `wake_hints` shutdown regression, a lane waiting behind another
dispatch generated no token and made no coordinator call on shutdown
or sibling failure, with hints enabled and disabled.

With `quote_all_identifiers` on and off, fresh schemas allowed the
concurrency ceiling to drop below two active reservations. Both schemas
also allowed inline and reference payload scrubbing. Replaying the two
migrations preserved the reservations and scrubbed rows. PostgreSQL still
refused an excess unstarted count and a missing payload digest.
The operator console passed type checks, lint, build, 10 unit tests and
14 Chromium tests. The queue test verified that dot segments cannot open
an inspector and that a valid selection opens reconciliation for the
selected queue.

All 131 selected PostgreSQL tests also passed individually with a fresh
`WDRR_TEST_DATABASE_URL` per test. This covered `admission_postgres`,
`audit_reporting_schema_postgres`, `claim_postgres`, `completion_postgres`,
`coordinator_postgres`, `operational_control_schema_postgres`,
`outbox_dispatch_postgres`, `retention_postgres`, `ring_postgres` and
`schema_postgres`. The selection also included the lock probes in
`cancellation_postgres` and `expiry_postgres`, displaced handoff and
single-slot recovery cases in `claim_worker` and two renewal lock cases
in `worker_retry_postgres`.
The retention retry tests isolate each content class and injected fault
in a separate case. Ten forced coordinator expiry runs verified renewal
refusal, reacquisition with a new fence and counter exhaustion. Three
additional runs of both single-slot tests passed with natural lease expiry.
Across six windows and four time zones, PostgreSQL accepted cutoffs at
and just above Julian day zero and refused cutoffs one microsecond below it.

The PostgreSQL ring, queue dispatch, partition operations and recovery plan
fixtures passed on PostgreSQL 17.10. The queue dispatch rate lookups used the
user-rate primary key with four shared buffer hits and no filtered rows. Before
and after index creation, the upgrade check used the active FIFO index
for a bounded lookup per lease (6,000 shared hits over 2,000 leases).
A separate sweep of 210 combinations of lease position, queue size,
stored count and head matched the expected preflight outcomes on each
side of index creation.

Eight concurrent `migrate-source` processes succeeded on each of a fresh
installation, replay and replay under `REPEATABLE READ`. Each run left
33 successful versions and no advisory locks. With a quoted schema and
a second installation on the search path, migration refused each missing
scheduler table and the missing SQLx ledger, then succeeded after each
restoration. The preflight and forward SQL agreed on 16 enqueue column
definitions with identifier quoting enabled and disabled.
Direct handoff SQL rolled back both files on an incompatible constraint
and replayed successfully after resolving the conflict, including with
quoted identifiers.
The two-store audit CLI verified migration, replay, delivery,
shutdown and conflict refusal. Formatting, workspace and standalone library
checks, Clippy, doctests, tracing and the OpenAPI snapshot passed. These
finite checks leave application workload and storage acceptance open.

## Milestone 0: contract and operational choices

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M0.01 | Fairness key and tenant isolation | Present: core `PartitionKey`, scoped rate keys; decisions 0001/0013/0016. Application identity mapping remains its boundary. |
| M0.02 | Weight/quantum/cost/deficit/quota/retry/lease/handler bounds and defaults | Present library contract: validated explicit core configuration/timing/backoff values and durable constraints. Applications select numeric profiles; the library supplies no universal deployment defaults. |
| M0.03 | Visit semantics and benchmark-selected scan budget | Present library semantics: pure reference matrix and independent durable oracle/generated comparisons. Representative scan-budget tuning is deferred under 0094. |
| M0.04 | FIFO/rate/fairness/start-flow guarantees and actual-start measurements | Present library guarantees: committed-claim fairness, FIFO and atomic start authorization (0013/0014/0017). Actual provider network-start timing and slot-utilization acceptance are application/deferred-load responsibilities. |
| M0.05 | Handoff/cap/margin numeric ranges and stalled-worker progress | Present library contract and coverage: validated `HandoffLimits`, decline/reaper/renewal and worker-loss fixtures, plus both natural-expiry concurrency-one regressions in 0110. Applications choose operational timing values. |
| M0.06 | Independent provider rate/concurrency changes | Present: decisions 0065/0067/0068, policy ports, PostgreSQL audited updates and management controls. Final functional verification is recorded in 0110. |
| M0.07 | Dedicated PostgreSQL, pools, backups and test database strategy | Present library test strategy: disposable PostgreSQL fixtures and explicit test URL. Production deployment, pool budgets, backups and restore acceptance are application-owned under 0109. |
| M0.08 | Cache boundaries and fallback/rebuild | Present: 0104 bounds typed L1/Redis projection identity, bytes, residency, operations and exact-key rebuild. Real PostgreSQL composition preserves state under loss/outage, enforces known versions and retains source errors. Cached advice cannot suppress 0103 polling or bypass fenced execution. Application sizing/performance remains an external gate. |
| M0.09 | Application lifecycle commands/events | Present implementation: scoped cancellation/expiry, retry wake and application event callbacks. The required control surface is enumerated in 0110, including independently authorized shared user-rate controls at all three scopes (0102). Final functional and live HTTP verification is recorded in 0110; unnamed additional controls are not requirements. |
| M0.10 | Retention windows/bounds/history/deduplication | Present library contract: 0084, independent explicit windows, bounded scrubbing, retained identity/digests/audit. Application window selection and representative storage acceptance remain gates. |
| M0.11 | Throughput, latency, failover, queue-age, recovery and slot SLOs | Application gate: synthetic captures are available; no approved representative workload/SLO profile is supplied in the repository. |
| M0.exit | Approved semantics/config/load profile/out-of-scope list | Present library semantics, validated configuration and explicit 0083/0084/0094/0109 scope. Final local verification is recorded in 0110; workload profiles and operational approval remain external. |

## Milestone 1: contracts

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M1.01 | Typed IDs, leases, fences, weight, quantum and cost | Present: core model/policy and public API tests. |
| M1.02 | Versioned job/outcome/retry/config contracts | Present: core `contracts.rs`, policy config/retry and public API tests. |
| M1.03 | Separate claimed and committed-start handler input | Present: `ClaimedJob`/`StartedAttempt`, fenced start and worker marker tests. |
| M1.04 | Independent positive provider interval/concurrency values | Present: `ProviderLimits` and normalization/bounds tests. |
| M1.05 | Handoff capacity and timing validation | Present: `HandoffLimits`, PostgreSQL claim/start enforcement and tests. |
| M1.06 | Scoped-user interval precision and key scope | Present: `UserRateLimit`/`UserRateScope`, all-scope dispatch diagnostics and start contention coverage. |
| M1.07 | Versioned inline/reference payloads and size/sensitivity limits | Present generic contracts: versioned inline/opaque-reference payloads and bounded payload/outbox validation. Applications own domain encoding and content sensitivity; the generic library does not inspect business payloads. |
| M1.08 | Repository, handler, clock and outbox traits | Present: repository/handler/publisher ports and dependency-free core MonotonicClock (0105). Cache uses the clock for local expiry/regression generations; PostgreSQL remains the sole durable time authority. |
| M1.09 | Structured errors, tracing, flags and validation | Present library implementation: typed errors/configuration, default-disabled tracing (0088), optional telemetry/SDK integration (0106) and independently checked feature boundaries. Exporter resources/overhead remain application/deferred-load responsibilities. |
| M1.10 | Local container-backed PostgreSQL tests | Present: shared disposable fixture and ignored integration tests, CI explicitly includes them. |
| M1.exit | Reviewed public contracts/config and generic core | Library verification recorded in 0110: public contracts/configuration compile across supported features; core has no normal dependencies. No release or production approval is implied. |

## Milestone 2: persistence and admission

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M2.01 | All durable state/audit/outbox tables | Present: migrations and schema/upgrade tests. |
| M2.02 | Lifecycle/counter/FIFO/policy constraints | Present: schema plus dedicated policy/retention schema tests. |
| M2.03 | Bounded active/recovery/expiry/outbox/inspection indexes | Present: migrations and [filtered inspection plans](../crates/wdrr-scheduler-postgres/benchmarks/inspection-filters-pg17.txt) for missing and sparse matches. Representative workload validation remains deferred under 0094. |
| M2.04 | Idempotent admission and exact user/provider/global quotas | Present: `admission.rs`, concurrent admission/conflict tests, post-lock expiry and year-range checks, and retention digest retries. |
| M2.05 | Resolve effective identity before transaction | Present interface boundary: `NewJob` already carries the resolved effective user. Application resolution is not implemented by the generic library. |
| M2.06 | Persist modes, weights, rates, concurrency and limits | Present schema/provisioning and audited supported updates, including shared user-rate mutation (0102). `provisioning_postgres` checks initial slot ranges, rollback and corrected creation. The concrete management control map and final checks are recorded in 0110. |
| M2.07 | Partition and user-queue inspection | Present: inspection/health/active-queue/dispatch ports and scoped HTTP reads. Optional provider and user queue display aliases, exact alias queries, and audited PostgreSQL setters under [0112](decisions/postgres.md#decision-0112). The partition management write profiles include the [0113](decisions/management.md#decision-0113) alias setters used by the operator console. |
| M2.08 | Application reference, expiry and lifecycle correlation | Present: job contracts/schema, stable job and transition/delivery IDs, inspection tests. |
| M2.exit | Concurrent admission proof and representative plans | Present finite concurrent admission/idempotency/quota proof and captured synthetic sparse/dense plans. Final functional verification is recorded in 0110; representative workload plans remain deferred under 0094. |

## Milestone 3: strict dispatch

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M3.01 | Durable owner/expiry/renewal/fencing | Present: coordinator adapter/tests, including shorter same-owner acquisition and renewal, and runtime takeover fixtures. `wake_hints` tests pool-wide timing validation before token generation. |
| M3.02 | Persisted bounded active ring/cursor | Present: [0115](decisions/postgres.md#decision-0115) pairs the cursor and turn boundary in the initial schema. `schema_postgres`, `ring_postgres` and `durable_dispatch_postgres` cover funded takeover, reactivation, blocked laps, deadline skips, repeated shared-rate losses and retained credit. `dispatch_retry_postgres` checks the skip under retry and fence loss. |
| M3.03 | Durable quantum/credit/debit/cursor with revalidation | Preparation and claim use fenced transactions with exact durable oracle tests. `ring_postgres` checks deadline budgets after queue and head lock waits and rechecks shared rates against retry readiness under contention. `dispatch_retry_postgres` checks stale candidates, clock refresh, lock order and coordinator expiry. It verifies shared-rate rechecks under stronger pool defaults and outer rollback before retry with pool cleanup paused. `durable_dispatch_postgres` covers competing first starts across providers and tenants, preserved credit and immediate service for the next user. `partition_runner` checks continued service under conflicting defaults. |
| M3.04 | Reserve concurrency/unstarted capacity without charging rates | Present: claim/start/decline/recovery adapters and capacity tests. |
| M3.05 | Fenced leases and no-work wake hints | Present: fenced leases and 0103 bounded database-time wake advice with explicit runner/pool integration. `queue_dispatch_postgres` verifies that a later outstanding lease blocks a restored head through recovery. Complete-prefix hints combine readiness and shared slots. Monotonic waits include read time and cannot extend normal polling. Prompt scans, fallback, shutdown and lock independence have public-port/PG coverage. `wake_hints` checks that both pool entry points reject an invalid second lane’s combined `ClaimTiming` before dispatch. Cache projection/rebuild remains separate. |
| M3.06 | Bounded jittered transaction-conflict retry and database time | Present: explicit bounded known-abort retries and application-owned jitter cover the audited PostgreSQL application writers (0090–0101); the additive 0102 shared user-rate writer also exposes explicit retry and known-abort, exhaustion/drop and competing policy/start race coverage. The [source coverage audit](decisions/retries.md#decision-0101-production-writer-coverage-audit) traces the 31 writer/recovery modules then present, per-operation boundaries and deliberate read/discovery/migration exclusions. Original authority/commands and fresh locked state/time are revalidated; rollback/race/runtime evidence is recorded per decision. Legacy constructors stay single-attempt. Admission includes a real engine serialization conflict; other injected SQLSTATEs are not engine deadlock-cycle or wire-commit-loss proof. Live job backoff (0089) is separate. |
| M3.07 | Reference/property tests for shares/FIFO/rates/deficit | Present bounded coverage: core's 144-case weight/cost matrix, independent durable oracle and seeded generated cases, overlapping FIFO/capacity/rate races (0085/0086), plus real cache failure fixtures (0104). The concrete property map, limits and final functional verification are recorded in 0110. Representative shares/load acceptance stays deferred. |
| M3.exit | Multi-replica strict behavior, unique leases and progress | Present finite library proof: concurrent coordinator/worker, takeover, unique-lease, capacity, rate and progress fixtures plus application-writer retry integration. Final runs are recorded in 0110; deployment/load acceptance remains external. |

## Milestone 4: lifecycle and reliability

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M4.01 | Start fencing/rates/decline/refund/handoff recovery/idempotency/renewal | Present library mechanics: attempt-start/decline/reapers/renewal and tests. `attempt_start_postgres` and `claim_worker` verify rollback after slow rate writes and refusal before either charge when a slot exceeds the export range. The handler receives stable job ID; actual provider idempotency propagation is application-owned and needs cutover evidence. |
| M4.02 | Success/failure/jittered retry/cancel/expiry/lease recovery | Lifecycle adapters and worker/recovery runners use explicit retry policy and backoff (0089). `retry_postgres` and `insufficient_window_postgres` cover the maximum signed microsecond delay. |
| M4.03 | Once-only FIFO/counter terminal updates | Completion, failure, cancellation, expiry and recovery tests cover rollback, replay and token fencing. `completion_postgres` and `claim_postgres` verify live outcomes, concurrent handoff recovery and expired attempts behind a restored head, followed by dispatch of the earlier job. |
| M4.04 | Transactional outcome outbox | Present: terminal transactions and deterministic delivery IDs. |
| M4.05 | Transport-neutral publisher/acknowledgement/idempotency guidance | Present: `OutboxPublisher`, fenced [next-eligibility dispatch](decisions/lifecycle.md#decision-0116), polling runner, retry/restart tests and `outbox_dispatch_postgres` checks for expiry during lock waits and prompt refusal of stale receipts. [0117](decisions/operations.md#decision-0117) aligns bounded health counts with dispatch eligibility. PostgreSQL, HTTP, metrics and console tests cover the required `not_yet_eligible` count. `recovery_plans.sql` checks idle discovery. Actual transport/consumer deduplication remains application integration. |
| M4.06 | Bounded reconciliation and audited scoped repair | Present: queue/partition/global check/repair ports, adapters, independent HTTP permissions and tests. |
| M4.07 | Application-issued idempotent cancel/expiry and deadline reaper | Present: scoped and legacy ports, HTTP lifecycle constructors, worker/reaper races. |
| M4.08 | Bounded retention preserving active work/history/deduplication | Present library slice: 0084 schema/adapter/runner and concurrent maintenance tests. `retention_postgres` checks frozen sweeps, revisits under sustained arrivals, the earliest PostgreSQL cutoff and refusal of invalid cursors before pool access. Identity deletion/FK deletion is intentionally excluded; representative windows/storage validation remains deferred under 0094. |
| M4.09 | Audited queue hold/release; optional quarantine excluded | Present: hold adapter/HTTP and tests. No requirement to add quarantine under 0083. |
| M4.exit | Crash/outage/rate contention/retention concurrency acceptance | Present finite library fault/race proof: worker loss before/after start, takeover, connection loss, response suppression, stale-token refusal, publisher outage/replay, rate contention and concurrent retention. Exact fixture limits are recorded in 0110. Physical database failover, external provider effects and representative maintenance acceptance are application/deferred-load gates. |

## Milestone 5: operations

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M5.01 | Authenticated job/policy controls | The 0110 required-control map covers 31 generated operations and fifteen constructor profiles, including independently authorized shared user-rate controls (0102). Decision 0110 records the live workflow checks (164 requests, 718 assertions). `management_postgres` and `user_rate_http` cover JSON object enforcement. `outbox_http` checks lossless cursor precision before parsing. |
| M5.02 | Deployment validation of bounded eligibility/readiness | Application gate: bounded sampled reports/tests and query plans exist; representative eligibility/readiness workload acceptance absent. |
| M5.03 | Head/depth/weight/deficit/blockers/quota/position diagnostics | Present bounded snapshots/pages through inspection/dispatch/eligibility adapters and management tests. Readouts are not execution authority or unbounded totals. |
| M5.04 | Audited pause/drain/rate/weight/cancel/retry/repair | Present for the listed provider/queue/lifecycle and bounded repair controls, including 0102 exact shared user-rate updates and independent live HTTP workflows. `provider_rate_postgres` and `user_rate_postgres` check that out-of-range slots leave policy and audit unchanged. Terminal replay/bulk retry are not silently assumed required or delivered. |
| M5.05 | OpenTelemetry integration, useful histograms, bounded labels | Present reference implementation: bounded management Prometheus diagnostics, optional tracing and 0106 fixed-operation runtime histograms with explicit buckets and SDK/privacy/error/drop coverage. Application-owned stdout/OTLP metrics/traces example and pinned Collector/Prometheus/Grafana reference are wire-validated for counts, buckets/resources, three traces, two provisioned dashboards and nineteen queries. Actual deployment resources/authentication, workload-derived buckets/alerts and overhead remain application/deferred-load gates. |
| M5.06 | Reporting store or read-replica audit/history delivery | Present reference implementation: 0107 core/source ports, atomic capture/backfill, indexed next-eligibility rotation, bounded JSON generation leases/ack, generic reporter and separate application PostgreSQL sink. `audit_reporting_schema_postgres` verifies enqueue column validation and claims after a reviewed repair. `audit_reporting_delivery_postgres` checks stale and committed receipts under contention. Five real dual-store fixtures verify immutable durable acceptance, least privileges, no source locks, ack/response/timeout/abort replay and conflicts. Runnable command, role/migration/restore runbook and independent two-store CLI/SIGTERM CI validator pass locally. Production sink access/durability/restore and deferred load/storage/lag acceptance remain application gates. |
| M5.07 | Recoverable Redis configuration/hint/read projections | Present: 0104 optional bounded L1/Redis policy, candidate, management and wake projections with provenance, expiry, version floors, source fallback and exact-key refresh. Cache tests check indexed LRU eviction, expiry and independent read/write budgets. Real PostgreSQL/Redis fixtures check state preservation and claim/start revalidation; continuous runners retain polling under far-future advice/loss. Deployment sizing/load remains separate. |
| M5.08 | Application failover/outage/restore/shutdown drills | Present library runbooks and finite recovery/shutdown/fault fixtures. Application-specific deployment/restore rehearsals are excluded from library delivery by 0109. |
| M5.exit | Supported diagnosis/remediation APIs and dashboards | Present supported control/diagnostic APIs, runbooks and runtime/management dashboard references. Required scope is enumerated in 0110 with final local verification. Application-authenticated deployment and production dashboard acceptance remain application-owned. |

## Milestone 6: deployment and resilience

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M6.01 | Independently scaled admission/API/coordinator/worker roles | Application-owned; excluded from library delivery: standalone roles and deployment/scaling examples. |
| M6.02 | Unique pod instance IDs and stop claims on termination | Library ports accept caller identities/tokens and provide bounded shutdown; pod ID generation and process hosting are application-owned. |
| M6.03 | Grace period above handler timeout plus completion margin | Library timing contracts/runbooks exist; concrete termination grace and deployment rehearsal are application-owned. |
| M6.04 | Bounded PostgreSQL pools and PgBouncer | Applications supply PostgreSQL pools; PgBouncer configuration/backend-reuse validation are outside library delivery. |
| M6.05 | Scaling/roll/eviction/network/failover/publisher-backlog recovery | Finite library worker-loss/takeover/connection/response-suppression fixtures remain. Orchestrator/network/database deployment acceptance is application-owned. |
| M6.06 | Isolated PostgreSQL resource budgets | Application-owned provisioning/resource budgets; no deployment assets required. |
| M6.exit | Safe failover under replica churn and expected-peak SLOs | Application rollout/SLO gate, excluded from library completion under 0109. |

## Milestone 7: load and cutover

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M7.01 | Separate admission/claim/completion/maintenance/admin benchmarks | Deferred under 0094: existing query-plan/dispatch/retention captures are retained; representative separated-operation benchmark acceptance is not claimed. |
| M7.02 | Noisy/quiet/weights/costs/shared rates/long calls/quotas/readiness | Deferred integrated workload acceptance under 0094. Finite reference/durable/worker/admission correctness cases remain part of library verification in 0110. |
| M7.03 | Sparse/dense/stress populations/cache loss/lifecycle races | Deferred representative population/stress acceptance under 0094. Finite cache-loss/outage/rebuild and lifecycle/race fixtures (0085/0086/0104) remain verified library requirements. |
| M7.04 | Retention under concurrent lifecycle/admission/publication | Deferred representative retention/storage/vacuum/window acceptance under 0094. Existing load harness/captures are retained but not executed in final library verification; ordinary retention concurrency safety fixtures remain included. |
| M7.05 | Lock/transaction/I/O/autovacuum/index/pool measurements | Deferred under 0094: existing synthetic instrumentation/captures do not establish production capacity or isolated latency causation. |
| M7.06 | Isolated provider canary | Application gate: no provider integration/canary environment or acceptance result is supplied. |
| M7.07 | Observed shares/queue age versus reference model | Deferred representative shares/age and numeric-threshold acceptance under 0094. Exact finite oracle/property comparisons remain part of library correctness verification. |
| M7.08 | Stop-admission rollback and durable/domain reconciliation | Present library drain and bounded repair interfaces/runbooks. Domain reconciliation, application rollback rehearsal and enablement approval are application-owned under 0109. |
| M7.exit | Provider/SLO/rollback acceptance and approved enablement | Application gate: not achieved by library tests; no production approval is inferred from the implementation request. |

## Library delivery and external follow-up

- Preserve the known-abort retry boundaries, fresh locked state/time, caller
  authority and stable idempotency identities when adding application writers.
- Keep cache advice non-authoritative, bounded and recoverable; preserve source
  errors, normal polling and current PostgreSQL claim/start gates.
- Load/performance/storage/SLO execution remains deferred under 0094, including
  both dedicated load binaries. Existing harnesses and historical captures remain.
- Applications own profiles, providers, transport/idempotency, credentials,
  hosting/pools, deployment/failover/restore/canary/rollback acceptance and
  production approval. Those gates are open and are not library prerequisites.
- Quarantine/successor release (0083) and partitioned scheduling (Milestone 8)
  remain optional future capabilities, not missing required library features.

## Historical verification

The original [branch checklist](decisions/delivery.md#decision-0087) and inventory
baseline were recorded on `feat/main-implementation` at `aa2127e`. The
[completion audit](decisions/delivery.md#decision-0110) verifies the library
source and test tree at `66d8d79` and records which local checks ran. That audit
did not trigger hosted CI. [Decision 0111](decisions/delivery.md#decision-0111)
records subsequent repository cleanup verification.
