# Main implementation requirement inventory

This inventory reconciles the active [roadmap](0003-implementation-plan.md) with
source and test coverage inspected on `feat/main-implementation`. The baseline
inventory was recorded against `aa2127e`; subsequent capabilities are noted inline.
It is an implementation inventory, not a release or production-readiness claim.
`Present` means source and relevant test coverage exist; it does **not** mean the
full final verification suite has run on the eventual release commit. `Partial`
means a named part remains incomplete. `Missing` identifies absent implementation.
`Application gate` identifies consuming-application rollout responsibility, not a
library completion gate. [0109](decisions/delivery.md#decision-0109) excludes standalone
hosting/deployment assets and their validation from library delivery.

The [branch checklist](decisions/delivery.md#decision-0087) remains authoritative
for delivery tracking. Decisions 0083/0084 keep retention required and quarantine
optional. Milestone 8 remains optional and measurement-gated. Required library
semantics remain unchanged; application deployment requirements are excluded by
0109. User-directed sequencing in
[0094](decisions/delivery.md#decision-0094) defers load-test
execution and workload/performance/storage acceptance to a later phase. Rows
below retain those production requirements as open; the deferred load gates do
not block current main implementation delivery. Functional correctness, race,
failure and regression coverage remains in the current phase.

Source shorthand below: core = `crates/wdrr-scheduler-core`, postgres =
`crates/wdrr-scheduler-postgres`, runtime = `crates/wdrr-scheduler-runtime`,
management = `crates/wdrr-scheduler-management`, cache =
`crates/wdrr-scheduler-cache`. Source modules are under `src/`;
referenced test binaries are under that crate's `tests/`. Coverage references
identify what to inspect/run, not a claim of a fresh passing execution.
Related source modules now live in domain directories; see the
[module map](../.github/agent-guides/implementation.md#module-organization).
Test binary names are unchanged. The original verification record below refers
to its recorded commit; cleanup verification is tracked separately in 0111.

## Required invariants

| ID | Requirement | Current evidence and remaining verification |
| --- | --- | --- |
| N1 | Shared durable queue, credit, rate and lease state | Present: postgres schema and admission/ring/claim/attempt-start modules; `durable_dispatch_postgres` compares durable state. The final functional runs in 0110 include the finite multi-replica fixtures. |
| N2 | One active fenced strict coordinator | Present: postgres `dispatch/coordinator.rs`, `coordinator_postgres`, runtime takeover drills. Deployment churn acceptance is application-owned under 0109. |
| N3 | Per-user/provider FIFO | Present: claim/completion/retry/recovery adapters; runtime pool and durable-dispatch tests check predecessor/head/sequence state. |
| N4 | Current coordinator/job tokens authorize mutations | Present: claim, attempt-start, renewal and completion checks; takeover and old-token tests. |
| N5 | Shared provider/user rate ceilings | Present: fenced provider/shared-user start checks, cross-partition scope tests and audited existing-row user-rate mutation with independent HTTP/live workflows (0102). |
| N6 | Weights cannot bypass rate/concurrency ceilings | Present: ring credit separate from claim/start gates; durable-dispatch capacity/rate scenarios. Representative share measurement is deferred under 0094. |
| N7 | Terminal state, counters, head and outbox commit together | Present: lifecycle transactions and rollback/replay tests; pool completion-error fixture checks rollback and exact state. |
| N8 | Cache/process/transport are not authority | Present: PostgreSQL execution remains authoritative. 0104 real PostgreSQL/Redis integration verifies stale/lost/unavailable cache fallback, durable-state preservation, held/FIFO/fence/start refusals and continuous runner/pool polling. Cached advice implements no authoritative port. |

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
| M2.03 | Bounded active/recovery/expiry/outbox/inspection indexes | Present: migrations and query-plan captures; representative workload validation remains deferred under 0094. |
| M2.04 | Idempotent admission and exact user/provider/global quotas | Present: `admission.rs`, concurrent admission/conflict tests and retention digest retries. |
| M2.05 | Resolve effective identity before transaction | Present interface boundary: `NewJob` already carries the resolved effective user. Application resolution is not implemented by the generic library. |
| M2.06 | Persist modes, weights, rates, concurrency and limits | Present schema/provisioning and audited supported updates, including shared user-rate mutation (0102). The concrete management control map and final checks are recorded in 0110. |
| M2.07 | Partition and user-queue inspection | Present: inspection/health/active-queue/dispatch ports and scoped HTTP reads. Optional provider and user queue display aliases, exact alias queries, and audited PostgreSQL setters under [0112](decisions/postgres.md#decision-0112). The partition management write profiles include the [0113](decisions/management.md#decision-0113) alias setters used by the operator console. |
| M2.08 | Application reference, expiry and lifecycle correlation | Present: job contracts/schema, stable job and transition/delivery IDs, inspection tests. |
| M2.exit | Concurrent admission proof and representative plans | Present finite concurrent admission/idempotency/quota proof and captured synthetic sparse/dense plans. Final functional verification is recorded in 0110; representative workload plans remain deferred under 0094. |

## Milestone 3: strict dispatch

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M3.01 | Durable owner/expiry/renewal/fencing | Present: coordinator adapter/tests and runtime takeover fixtures. |
| M3.02 | Persisted bounded active ring/cursor | Present: ring adapter, ring tests and scan-budget oracle comparisons. |
| M3.03 | Durable quantum/credit/debit/cursor with revalidation | Present: preparation/claim transactions and exact durable oracle tests. |
| M3.04 | Reserve concurrency/unstarted capacity without charging rates | Present: claim/start/decline/recovery adapters and capacity tests. |
| M3.05 | Fenced leases and no-work wake hints | Present: fenced leases and 0103 bounded database-time wake advice with explicit runner/pool integration. Complete-prefix hints combine readiness/shared slots; monotonic waits include read time and cannot extend normal polling. Prompt scans, fallback, shutdown, all-lane validation and lock independence have public-port/PG coverage. Cache projection/rebuild remains separate. |
| M3.06 | Bounded jittered transaction-conflict retry and database time | Present: explicit bounded known-abort retries and application-owned jitter cover the audited PostgreSQL application writers (0090–0101); the additive 0102 shared user-rate writer also exposes explicit retry and known-abort, exhaustion/drop and competing policy/start race coverage. The [source coverage audit](decisions/retries.md#decision-0101-production-writer-coverage-audit) traces the 31 writer/recovery modules then present, per-operation boundaries and deliberate read/discovery/migration exclusions. Original authority/commands and fresh locked state/time are revalidated; rollback/race/runtime evidence is recorded per decision. Legacy constructors stay single-attempt. Admission includes a real engine serialization conflict; other injected SQLSTATEs are not engine deadlock-cycle or wire-commit-loss proof. Live job backoff (0089) is separate. |
| M3.07 | Reference/property tests for shares/FIFO/rates/deficit | Present bounded coverage: core's 144-case weight/cost matrix, independent durable oracle and seeded generated cases, overlapping FIFO/capacity/rate races (0085/0086), plus real cache failure fixtures (0104). The concrete property map, limits and final functional verification are recorded in 0110. Representative shares/load acceptance stays deferred. |
| M3.exit | Multi-replica strict behavior, unique leases and progress | Present finite library proof: concurrent coordinator/worker, takeover, unique-lease, capacity, rate and progress fixtures plus application-writer retry integration. Final runs are recorded in 0110; deployment/load acceptance remains external. |

## Milestone 4: lifecycle and reliability

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M4.01 | Start fencing/rates/decline/refund/handoff recovery/idempotency/renewal | Present library mechanics: attempt-start/decline/reapers/renewal and tests. Handler receives stable job ID; actual provider idempotency propagation is application-owned and needs cutover evidence. |
| M4.02 | Success/failure/jittered retry/cancel/expiry/lease recovery | Present: lifecycle adapters, worker/recovery runners, backoff policy/adapter (0089). |
| M4.03 | Once-only FIFO/counter terminal updates | Present: completion/failure/cancellation/expiry/recovery tests including rollback/replay and token fencing. |
| M4.04 | Transactional outcome outbox | Present: terminal transactions and deterministic delivery IDs. |
| M4.05 | Transport-neutral publisher/acknowledgement/idempotency guidance | Present: `OutboxPublisher`, fenced dispatch, polling runner and retry/stalled publisher tests. Actual transport/consumer deduplication remains application integration. |
| M4.06 | Bounded reconciliation and audited scoped repair | Present: queue/partition/global check/repair ports, adapters, independent HTTP permissions and tests. |
| M4.07 | Application-issued idempotent cancel/expiry and deadline reaper | Present: scoped and legacy ports, HTTP lifecycle constructors, worker/reaper races. |
| M4.08 | Bounded retention preserving active work/history/deduplication | Present library slice: 0084 schema/adapter/runner and concurrent maintenance tests. Identity deletion/FK deletion is intentionally excluded; representative windows/storage validation remains deferred under 0094. |
| M4.09 | Audited queue hold/release; optional quarantine excluded | Present: hold adapter/HTTP and tests. No requirement to add quarantine under 0083. |
| M4.exit | Crash/outage/rate contention/retention concurrency acceptance | Present finite library fault/race proof: worker loss before/after start, takeover, connection loss, response suppression, stale-token refusal, publisher outage/replay, rate contention and concurrent retention. Exact fixture limits are recorded in 0110. Physical database failover, external provider effects and representative maintenance acceptance are application/deferred-load gates. |

## Milestone 5: operations

| ID | Roadmap requirement | Status, evidence, remaining action |
| --- | --- | --- |
| M5.01 | Authenticated job/policy controls | Present implementation: the 0110 required-control map covers 31 generated operations and fifteen constructor profiles, including independently authorized shared user-rate controls (0102). Final permission/audit/generated/live-workflow checks are recorded in 0110 (164 requests, 718 assertions). |
| M5.02 | Deployment validation of bounded eligibility/readiness | Application gate: bounded sampled reports/tests and query plans exist; representative eligibility/readiness workload acceptance absent. |
| M5.03 | Head/depth/weight/deficit/blockers/quota/position diagnostics | Present bounded snapshots/pages through inspection/dispatch/eligibility adapters and management tests. Readouts are not execution authority or unbounded totals. |
| M5.04 | Audited pause/drain/rate/weight/cancel/retry/repair | Present for the listed provider/queue/lifecycle and bounded repair controls, including 0102 exact shared user-rate updates and independent live HTTP workflows. Terminal replay/bulk retry are not silently assumed required or delivered. |
| M5.05 | OpenTelemetry integration, useful histograms, bounded labels | Present reference implementation: bounded management Prometheus diagnostics, optional tracing and 0106 fixed-operation runtime histograms with explicit buckets and SDK/privacy/error/drop coverage. Application-owned stdout/OTLP metrics/traces example and pinned Collector/Prometheus/Grafana reference are wire-validated for counts, buckets/resources, three traces, two provisioned dashboards and nineteen queries. Actual deployment resources/authentication, workload-derived buckets/alerts and overhead remain application/deferred-load gates. |
| M5.06 | Reporting store or read-replica audit/history delivery | Present reference implementation: 0107 core/source ports, atomic capture/backfill, bounded JSON generation leases/ack, generic reporter and separate application PostgreSQL sink. Five real dual-store fixtures verify immutable durable acceptance, least privileges, no source locks, ack/response/timeout/abort replay and conflicts. Runnable command, role/migration/restore runbook and independent two-store CLI/SIGTERM CI validator pass locally. Production sink access/durability/restore and deferred load/storage/lag acceptance remain application gates. |
| M5.07 | Recoverable Redis configuration/hint/read projections | Present: 0104 optional bounded L1/Redis policy, candidate, management and wake projections with provenance, expiry, version floors, source fallback and exact-key refresh. Real PostgreSQL/Redis fixtures check state preservation and claim/start revalidation; continuous runners retain polling under far-future advice/loss. Deployment sizing/load remains separate. |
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

The implementation source/test tree verified in [0110](decisions/delivery.md#decision-0110)
is `66d8d79`. The final documentation commit changes no runtime, schema, test,
feature, generated contract or validation-script input. The verification report
records the supported-feature, PostgreSQL/Redis, live HTTP, reference integration,
generated-artifact, lint, format, doctest and documentation evidence and limits.

- Preserve the known-abort retry boundaries, fresh locked state/time, caller
  authority and stable idempotency identities when adding application writers.
- Keep cache advice non-authoritative, bounded and recoverable; preserve source
  errors, normal polling and current PostgreSQL claim/start gates.
- Load/performance/storage/SLO execution remains deferred under 0094, including
  both dedicated load binaries. Existing harnesses and historical captures remain.
- Applications own profiles, providers, transport/idempotency, credentials,
  hosting/pools, deployment/failover/restore/canary/rollback acceptance and
  production approval. Those gates are open and are not library prerequisites.
- Hosted CI was not triggered: no push, merge or publication was authorized or
  performed. Local evidence does not claim hosted CI or production acceptance.
- Quarantine/successor release (0083) and partitioned scheduling (Milestone 8)
  remain optional future capabilities, not missing required library features.
