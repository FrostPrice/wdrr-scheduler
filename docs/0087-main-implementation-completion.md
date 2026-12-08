# 0087 — Main implementation completion

Status: Library implementation verified; load and application acceptance remain separate.

## Context

The final implementation branch is `feat/main-implementation`. Existing durable
adapters and finite validation fixtures do not establish completion of the
[roadmap](0003-implementation-plan.md). This checklist tracks remaining work
without treating production acceptance as a consequence of library tests.
User authorization keeps related implementation on this branch with small,
separate responsibility commits, overriding the usual separate-branch convention.

## Decision

The user clarified library-only delivery in [0109](0109-library-delivery-scope.md).
Deployment examples, standalone application hosts and PgBouncer/orchestrator
validation are excluded from this branch's completion requirements. Application
rollout gates and historical deployment todos below do not block the library.

Complete the reusable strict-mode scheduler and its supported operational
workflows. Preserve PostgreSQL authority, current-token fencing, FIFO, bounded
credit, shared rates, transactional outbox, audited controls and retained
idempotency. Optional quarantine and partitioned scheduling remain governed by
0083 and the roadmap, respectively.

The first implemented runtime addition is an opt-in bounded pool of existing
partition runner lanes. Each lane has an identified ready worker, its existing
dispatch/worker adapters, settings and token source. No lane claims again until
its current worker returns. The pool polls a fixed nonempty collection concurrently without detached
tasks or an intermediate job queue. PostgreSQL still serializes claim decisions.
Lanes sharing a partition should share a coordinator identity to use its current
lease; different identities retain normal lease contention and takeover semantics.
Worker identities must be distinct within the pool. Tokens remain globally unique.
Within one pool, dispatch steps for the same partition share a local mutex across
coordinator acquisition, ring preparation and claim. This prevents competing
local dispatch steps from repeatedly losing `SKIP LOCKED` opportunities. The
mutex ends before worker execution, is included in the dispatch timeout, and is
independent for each partition. It grants no durable authority and does not
replace PostgreSQL fencing across pools or replicas.

Shutdown stops all lanes and drains running workers. A lane error stops new work
in sibling lanes and drains them before returning the first observed error with
its lane index. Dispatch already in progress completes or reaches its timeout;
a returned unstarted claim follows the existing shutdown decline path. Dropping
the pool future remains abrupt cancellation and requires durable recovery, just
as dropping a single runner does. No provider cancellation is promised.

Historical capability sections below retain their original verification boundaries.
Current library completion and the final matrix are recorded in
[0110](0110-library-completion-audit.md).

## Acceptance checklist

User-directed sequencing in [0094](0094-main-implementation-before-load-validation.md)
keeps main implementation and functional verification in this delivery; load-test
execution and workload/performance acceptance are deferred to a later phase.

- [x] Reconcile every required Milestone 0–7 item against current implementation
  and evidence; distinguish library deliverables from application-owned gates.
  See the [requirement inventory](implementation-status.md); its partial/missing
  library rows remain required work. Application-owned deployment rows are not
  library completion gates under 0109.
- [x] Add bounded concurrent runtime orchestration with public API validation,
  overlapping real workers, capacity/FIFO checks, graceful shutdown and draining
  after errors. Preserve the sequential runner API.
- [x] Verify the named policy/lifecycle controls mapped in [0110](0110-library-completion-audit.md)
  through their permission, audit, generated-contract and live HTTP checks. The
  required surface includes shared user-rate updates at all three scopes;
  unspecified additional controls are not completion requirements.
- [x] Complete required observability, diagnostic and application integration
  deliverables; document any optional accelerator boundaries explicitly.
- Deployment assets/standalone hosting: excluded by 0109; consuming applications
  own pools, process identities, termination configuration and rollout validation.
- [x] Complete required maintenance/dispatch functional failure and correctness
  scenarios with reproducible fixtures and explicit limits, including the composed
  single-slot lost-handoff/started-worker recovery regression specified in 0110.
- [ ] Later phase (deferred under 0094): execute representative/stress dispatch
  and retention load tests and collect workload/performance/storage acceptance.
- [x] Run workspace/database functional verification, generated contract drift
  checks, live HTTP workflows and documentation checks on the final implementation;
  record load-binary exclusions explicitly until the later phase.
- Document application-owned profile/SLO, deployment/restore, provider canary and
  rollback responsibilities without requiring application acceptance for library
  completion or inventing results.

## Commit boundaries and consequences

Commit contracts before behavior, behavior with meaningful Rust tests, changed
live API workflows separately, and verified milestone evidence separately.
Inspect each staged diff. Do not push without authorization. Keep checklist items
open until their evidence has been inspected; this document does not declare any
milestone or production cutover complete.

## Current evidence

The [0107 reporting package](0107-durable-audit-reporting.md) now completes its
source/runtime interfaces, real application-owned PostgreSQL sink and runnable
operator command. Frozen-history backfill, generation leases, byte-bounded closed
JSON, immutable replay, least privileges, no source locks, ack/response failures,
shutdown/timeout/task abort and conflicts have finite source/dual-store fixtures.
The exact independent CI workflow passes locally, including actual delivery and
SIGTERM. All-feature workspace check/Clippy, eight doctests and 22 selected runtime
checks pass on `1b8e510`; source/default evidence is recorded in 0107. This closes
the reporting reference, not the broader controls, deployment, final verification
or user-deferred load/application acceptance items above.

The initial pool implementation adds no dependency or durable scheduling change.
Four supervisor tests cover empty configuration, stop-channel closure, sibling
drain after an error, and late errors during requested shutdown. A real
PostgreSQL test now runs four lanes against two provider permits and six jobs in
two three-job FIFOs. Two handlers must overlap in each wave. Handler-entry reads
verify the current FIFO head, terminal predecessors and bounded reservations.
Duplicate worker IDs are refused; shutdown preserves all six terminal outbox
intents, empty queue heads, zero credit and exact final capacity counts. Existing
sequential progression and shutdown-after-claim tests pass alongside it.
A second PostgreSQL scenario rejects the first job's outbox insert with a
fixture-only trigger while a sibling handler waits behind a semaphore. The pool
must remain pending until that sibling is released, then return the real storage
error. The failed completion rolls back without losing its lease or FIFO head;
the sibling commits success and four untouched successors stay pending. Removing
the trigger allows original-attempt completion and matching receipt replay with
no extra handler call. Partition/global counters and outbox totals remain exact.
A third PostgreSQL scenario holds one partition's writer row lock and observes
its coordinator query actually waiting on a PostgreSQL lock while another
partition commits success. Shutdown before writer release leaves the delayed
job pending without an attempt or lease. Exact per-partition/global counters
and one outbox event confirm isolation and safe delayed handoff.
These fixtures prove bounded runtime orchestration, transaction rollback and
pool supervision, not uncertain external outcomes or deployment failover.


The [runtime tracing feature](0088-runtime-tracing.md) now provides opt-in async
operation spans with application-owned subscribers/exporters and no identity,
payload or error-body capture. Default runtime tests, feature-enabled capture,
worker/pool/outbox/recovery/retention tests and all-target Clippy pass. Core stays
free of telemetry dependencies. This completes tracing instrumentation, while
histograms, exporter wiring, dashboards and workload overhead validation remain
open under the broader observability acceptance item.


The [backoff package](0089-jittered-retry-backoff.md) now provides a validated pure
capped equal-jitter policy and an opt-in live-worker decisions adapter, with
application-owned randomness and unchanged durable retry checks. Public arithmetic,
adapter delegation and PostgreSQL readiness/budget/deadline tests pass. Transaction
deadlock retry and broader remaining policy controls are separate open work.


The [admission transaction retry integration](0090-bounded-admission-transaction-retry.md)
now retries only privately classified PostgreSQL known-abort errors under explicit
attempt/backoff/source configuration. Legacy construction and sanitized errors
are preserved. Injected-abort, exhaustion, nonretryable-error, dropped-backoff,
revalidation and actual engine serialization fixtures pass. Other durable writer
integrations remain open in the requirement inventory; this does not complete
transaction retry across the scheduler.


The [fenced dispatch retry extension](0091-fenced-dispatch-transaction-retry.md)
adds explicit known-abort retry to coordinator acquire/renew, bounded preparation
and claim. Original fences/candidates/tokens and visit budgets are revalidated;
rollback tests verify no extra fence, quantum, debit or reservation. Takeover,
hold/pause changes, dropped backoff and duplicate-token errors keep their normal
outcomes. Admission shares the private loop without behavior changes. Later
writer integrations remain open; this is not scheduler-wide retry completion.


The [worker handoff retry extension](0092-worker-handoff-transaction-retry.md)
now covers explicit known-abort retry for start, decline and renewal. Snapshot
fixtures and runtime tests preserve once-only marker/rates/refund/audit, stored
lease lifetime and the handler authorization boundary through faults and races.
The selected PostgreSQL/runtime suites, all-feature build/Clippy and documentation
checks pass. Completion/job-retry/lifecycle/control/publication/retention retry
integration and the other inventory requirements remain open.


The [worker outcome retry extension](0093-worker-outcome-transaction-retry.md)
now covers explicit known-abort retry for success/failure/started cancellation and
live retry. Original result/event/delay inputs survive internal retries; full
state snapshots, receipt/readiness checks and real runtime scenarios prove
once-only durable transitions without handler or delay-selection replay. The
selected functional PostgreSQL/runtime suites and all-feature/documentation
checks pass. Other lifecycle/reaper/control/publication/retention integration and
remaining main functionality stay open; load execution is deferred under 0094.


The [application lifecycle retry extension](0095-application-lifecycle-transaction-retry.md)
now adds explicit known-abort retry to scoped/unscoped cancellation and individual
expiry candidates. Fresh locked revalidation preserves started-request semantics,
terminal receipts, FIFO/capacity and original audit/event inputs. Global/partition
expiry passes retain earlier commits on later failure. Functional regression
results are recorded in the milestone plan; other reaper/control/publication/
retention integrations and remaining inventory requirements stay open. Load
validation remains deferred under 0094.


The [lifecycle recovery retry extension](0096-lifecycle-recovery-transaction-retry.md)
now configures per-candidate known-abort retry for all six recovery adapters.
Handoff shares expired-only decline; started retry computes fresh readiness;
terminal reasons share one locked transition without switching reason on retry.
Snapshots and fault/race fixtures preserve refunds, FIFO/capacity, event/audit and
earlier candidate/category commits. The configured runtime scenario also verifies
later-category exhaustion and a clean finishing pass. Selected functional suites
and workspace checks pass as recorded in the milestone plan. Control/publication/
retention retries and other inventory requirements remain open; load validation
is still deferred under 0094.


The [publication and retention retry extension](0097-publication-retention-transaction-retry.md)
now retries outbox claim/ack writes independently without replaying the publisher,
and whole atomic retention passes with fresh time and blocker checks. Functional
fault/race fixtures preserve delivery fencing, complete scrub/audit rollback,
original identity and committed-only reports; actual runner composition preserves
shutdown and disabled-class boundaries. Selected checks and evidence are recorded
in the milestone plan. Administrative writer retry integration and remaining
inventory requirements stay open; load execution remains deferred under 0094.


The [queue and mode control retry extension](0098-queue-mode-control-transaction-retry.md)
now adds explicit known-abort retries to hold/release, weight, pause/resume and
drain/resume. Original desired state and actor/reason survive retries while fresh
locks revalidate current values, maxima and mode exclusions. Fault/race fixtures
preserve live leases, FIFO, earned credit, counters and rates; audit reflects the
actual committed before/after change. Final regression evidence is recorded in
the milestone plan. Other administrative writer retries and remaining inventory
requirements stay open; load execution remains deferred under 0094.


The [provider policy retry extension](0099-provider-policy-transaction-retry.md)
now adds explicit known-abort retry to rate, concurrency and unstarted-capacity
setters. Current anchors/slots, limits, usage and versions are reloaded under the
partition lock. Fault/race tests preserve start authorization and live reservations,
refuse newly invalid/busy requests, and audit actual committed before/after values
once. Regression evidence is recorded in the milestone plan. Retry wake,
provisioning/repair retry integration and remaining inventory requirements stay
open; load execution remains deferred under 0094.


The [conditional wake and provisioning retry extension](0100-retry-wake-provisioning-transaction-retry.md)
now retains exact original scope/observed version through wake retries and keeps
partition/global setup create-only. Fault/race fixtures preserve readiness-only
mutation, matching/conflicting creator semantics, audit scopes and admitted
runtime state. Scoped/flow/management and shared-loop regression evidence is
recorded in the milestone plan. Audited repair retry integration and remaining
main inventory requirements stay open; load execution remains deferred under 0094.


The [audited repair retry extension and writer audit](0101-audited-repair-transaction-retry.md)
now completes explicit retry integration for current PostgreSQL application writers.
Head/queue/partition/global repair recounts under normal locks with original budgets,
no-op/refusal semantics and atomic actual correction/audit. Eight new fault/race
cases preserve credit rules, leases/other scopes and fresh membership after real
admission. The source audit traces all 31 writer/recovery modules, including
shared/delegated boundaries and exclusions. Selected repair/management/shared-loop
and workspace evidence is recorded in the milestone plan. M3.06 is implemented;
other main inventory and final verification requirements remain open. Load
execution stays deferred under 0094.


The [0102 shared user-rate package](0102-shared-user-rate-controls.md) now has
exact-key public ports, anchor/audit migrations, audited existing-row setters and
inspection with explicit retry, and claim/start/diagnostic compatibility. Finite
cross-partition tests preserve shared slot serialization after stale claim decline;
all scopes retain initial mismatch refusal and accept explicit later versions.
Operations cover reader upgrades and wider exact authority. Selected PostgreSQL
and workspace evidence is recorded in the milestone plan. HTTP/live workflows and
remaining policy/start retry races are still pending; the broader checklist and
load deferral remain unchanged.


Shared user-rate backoff races now cover actual competing policy values and a
real fenced start committed during retry delay, with correct retained anchor and
audit before values. Thirteen setter/start PostgreSQL scenarios and PostgreSQL
all-target Clippy passed. The HTTP contract now names exact paths, constructor
profiles and independent permissions. Handler/artifact/live-workflow implementation
remains open, alongside the rest of the main inventory and deferred load gates.


The [0102 exact shared user-rate package](0102-shared-user-rate-controls.md) now
completes its independent HTTP controls, generated artifacts, live workflows and
operations guidance. Existing-row updates, retained anchors, claim/start policy
versions and exact shared authority are exercised through all three scopes.
The real loopback/PostgreSQL collection passed 164 requests and 718 assertions;
shutdown verified exactly three authenticated exact-key audits with none added by
repeats or denial. New Rust HTTP/PG/profile tests, the ordinary management
regression suite, workspace Clippy/doctests and generated-artifact lint/drift
checks passed. The milestone plan records verification scope and exclusions.
This closes 0102, not the broader remaining main implementation inventory or
user-deferred load and deployment acceptance.


The [0103 wake-advice package](0103-bounded-dispatch-wake-hints.md) now provides
public bounded read contracts and PostgreSQL timing observations using the shared
eligibility/blocker rules. Four new and four existing PostgreSQL cases prove
sample/time/deadline semantics and state preservation, including read-only access
under writer locks. The core consumer test, workspace Clippy and doctests passed.
Runner/pool wait integration and its deadline/floor/shutdown tests remain open;
this does not yet close M3.05 or the cache projection/rebuild requirements.


The [0103 wake-hint package](0103-bounded-dispatch-wake-hints.md) now completes
runner/pool integration and operational guidance. Explicit sources can shorten
configured waits without extending polling deadlines, delaying earlier scans,
holding dispatch locks or granting execution authority. The existing bounded
continuation pause can use advice; the real retry fixture showed why that is
needed without treating scan exhaustion as idle. Eight PostgreSQL scenarios,
eighteen ordinary runtime checks, workspace Clippy and three doctests passed in
final package checks. Operations document settings, query budgets and fallback.
M3.05 implementation is present. Redis/cache rebuild, other main implementation
requirements, final whole-project verification and user-deferred load/deployment
acceptance remain open.


The [0104 cache projection package](0104-recoverable-cache-projections.md) now has
an optional core-only member, exact typed source families and bounded provisional
candidate views. Six consumer tests, workspace checks/Clippy, three doctests and
dependency inspection passed. The fifth member isolates future client/serialization
work without changing existing runtime, HTTP or durable behavior. Physical cache
storage, expiry, codec, Redis fallback and rebuild remain open; this does not close
M0.08/M5.07 or the broader main checklist. Load execution remains deferred.


The 0104 cache package now has exact hashed identities and bounded closed typed
codecs, preserving all seven families, wide versions and timestamp precision.
Eighteen consumer checks, workspace check/Clippy and four doctests passed. The
serialization boundary stays in the optional member; core remains dependency-free.
This completes encoding/identity foundations, not physical cache storage, expiry,
Redis loss/fallback or rebuild. Those and remaining main implementation stay open;
load execution remains deferred under 0094.


The [0104 cache package](0104-recoverable-cache-projections.md) is now implemented:
bounded L1/opt-in Redis, exact closed codecs, expiry/version-floor/source fallback,
exact-key refresh and explicit cached wake advice. Real PostgreSQL/Redis fixtures
preserve durable state, refuse stale-advice hold/FIFO/fence/start bypass and retain
continuous runner/pool polling under far-future advice/loss. The 0105 clock port
is consumed only for local cache residency. Fifty cache checks (ten Docker-backed
fixtures), seven workspace doctests, workspace checks/Clippy, default/dependency
boundaries and operating guidance passed locally. M0.08/M5.07 and the generic clock
implementation are present. Broader controls, telemetry/reporting, deployment,
functional gaps, final exact-commit validation and external acceptance remain
tracked in the inventory; no goal completion or deferred load acceptance is implied.


The [0106 telemetry package](0106-runtime-telemetry-and-dashboards.md) now provides
fixed-operation runtime histograms, actual SDK/span privacy/drop/timeout checks,
runnable application-owned stdout/OTLP metrics/traces and pinned Collector/
Prometheus/Grafana references. The finite real pipeline verifies count/buckets/
resource mapping, three traces, two dashboards, nineteen expressions and the live
datasource, with sanitized exporter failure and scoped cleanup. M5.05 reusable
implementation is present. Application-authorized management scrapes and production
resource/alert/overhead acceptance are not inferred from the synthetic reference.
Reporting/history, hosting/control-scope reconciliation and final functional/
external acceptance remain in the inventory; the main goal stays open and load
workloads remain deferred under 0094.
