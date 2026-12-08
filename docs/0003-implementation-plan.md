# 0003 — WDRR scheduler implementation plan

Status: Active roadmap. Superseded by: none.

Library delivery follows [0109](0109-library-delivery-scope.md). The concrete
required-control and functional-coverage audit is recorded in
[0110](0110-library-completion-audit.md); historical broad “remaining controls”
phrases below are not additional unnamed feature requirements. Final local library
verification is recorded in 0110. Capability progress paragraphs below retain
historical evidence; the current requirement inventory separates library delivery
from deferred load and application acceptance.

Current delivery sequence: the user-directed [0094](0094-main-implementation-before-load-validation.md)
defers load-test execution and workload/performance acceptance until after main
implementation. Required functional/race/failure/regression checks continue;
production load criteria remain open for the later validation phase.

Current scope: [0083](0083-required-retention-optional-quarantine.md) keeps job
quarantine/sideline and successor release optional, only if needed. Retention
is required; [0084](0084-bounded-payload-retention.md) now implements
opt-in bounded terminal-payload and published-body scrubbing with separate
application-configured windows. Identity/lifecycle/delivery metadata and audit
remain indefinitely. Physical row deletion/archival are outside this capability;
representative maintenance load/storage validation remains a cutover requirement.
Supported cancellation, business-deadline expiry, queue hold/release,
idempotency, outbox, and lease/deletion safety remain required.

Historical capability progress: Milestone 1 has typed IDs, WDRR configuration
bounds, user-rate scope keys, versioned job contracts, a bounded coordinator fence, a retry
attempt budget, core validation, an application handler interface, an
outbox publisher port, a configurable new-event body-size validator, structural
execution timing bounds, provider and scoped-user rate-limit value contracts,
an unstarted-handoff limits value contract, an admission repository port, a
separate started-attempt handler contract, and a consumer-facing public API
test. A container-backed PostgreSQL integration-test fixture is available,
with `WDRR_TEST_DATABASE_URL` support for a running test database. Other
repository and clock interfaces and tracing remain open. Rust CI is
configured for the current contract and PostgreSQL integration checks on pull
requests and `main`.

Milestone 2 now has a [versioned PostgreSQL schema and admission
transaction](0021-postgres-admission-schema.md). It covers globally unique
job IDs, immutable-input retries, FIFO allocation, and exact pending quotas.
Create-only [partition policy provisioning](0024-partition-policy-provisioning.md)
and [global capacity provisioning](0025-global-capacity-provisioning.md) now
validate explicit values and record creation in the audit table. Policy updates,
additional admission validation, representative query plans, and the rest of
the durable lifecycle remain open.
Read-only [partition and user-queue inspection](0022-read-only-inspection.md)
now covers the first inspection queries; authenticated administration and
broader diagnostics remain later work.

The [Cargo workspace](0023-cargo-workspace-boundaries.md) now separates the
transport-neutral core from PostgreSQL adapters and tests. This changes
packaging only; milestone behavior and exit criteria are unchanged.

Retry timing and other Milestone 0 policy and service-level decisions are
still open. The [strict work-conserving policy](0013-work-conserving-provider-flow.md)
settles sleeping-credit and blocked-user behavior, but numeric slot-utilization,
scan-budget, and load-profile targets remain open. The
[rate/concurrency decision](0014-provider-rate-and-concurrency.md) and
[bounded handoff policy](0017-unstarted-lease-handoff-proposal.md) settle
provider dispatch without a second durable FIFO and claim-order fairness.
Numeric handoff settings and performance targets remain open; the claim
adapter is implemented.
The bounded [partition dispatch step](0045-partition-dispatch-step.md) and
[single-claim worker](0044-claimed-job-execution.md) are now implemented;
the sequential partition runner now supplies continuous claim polling and
worker readiness through one worker lane. It now declines a returned claim
when shutdown is observed before worker execution; token generation remains
application supplied.
A pure [WDRR decision engine](0020-pure-wdrr-decision-engine.md)
and small-ring reference tests cover queue-local credit and cursor rules.
The [PostgreSQL claim transaction](0028-fenced-postgres-claim.md) covers
durable debit and reservation, but not start-rate enforcement.

## Outcome

Deliver a reusable Rust scheduler that provides durable weighted deficit round
robin over per-user FIFO queues. It must operate correctly when an application,
scheduler, and workers have many container replicas. PostgreSQL is the
authoritative scheduler control plane. A transport-neutral transactional outbox
is the only integration boundary; delivery is application supplied.

The default product contract is **strict WDRR** per fairness partition:
`(namespace, tenant, provider)`. A later, explicitly configured partitioned
mode may trade global exactness for throughput; it is not part of the first
production cutover.

## Non-negotiable invariants

1. All replicas share durable queue, WDRR, rate, and lease state.
2. One strict partition has one active coordinator at a time, protected by a
   database lease and monotonically increasing fence.
3. A later job never overtakes a non-terminal earlier job in the same user
   queue.
4. Only the current job lease token can complete or renew a leased job;
   coordinator claims require the current partition fence.
5. User and provider rate limits are global within their documented scope.
6. Weight controls relative share; rate limits control absolute ceilings.
7. Terminal transitions, counters, FIFO heads, and outbox records commit
   together.
8. Redis, container identity, in-memory state, and any outbox delivery
   transport are never correctness dependencies.

## Milestone 0 — decisions and performance contract

- Confirm the default fairness partition key and tenant isolation model.
- Define valid ranges and defaults for `weight`, `quantum`, `cost`, maximum
  deficit, queue quotas, retry policy, lease duration, and handler execution budget.
- Verify the accepted WDRR visit semantics for empty, rate-limited,
  retry-waiting, and over-cost queues; choose the maximum queues examined per
  claim from benchmarks.
- Define strict guarantees: FIFO scope, global user-rate scope, provider-rate
  smoothness, expected fairness bounds, and the eligible-demand conditions for
  filling provider start slots. Strict WDRR applies to committed claims; track
  actual network starts separately.
- Choose and validate numeric ranges for `max_unstarted`, nonrenewable handoff
  timeout, and remaining-lease safety margin under the accepted
  [handoff policy](0017-unstarted-lease-handoff-proposal.md). Test progress
  when one worker stalls, including at provider concurrency one.
- Define valid ranges and reconfiguration behavior for provider `start_rate`
  and `max_in_flight` independently, including decreases with active leases.
- Select a dedicated PostgreSQL deployment, connection limits, backup/restore
  policy, and development/test database strategy.
- Confirm Redis L1/L2 cache boundaries and its PostgreSQL fallback/rebuild
  behavior; Redis is non-authoritative in the first release.
- Confirm required application lifecycle commands and domain-outbox events.
  Job quarantine/release remains optional under 0083.
- Define retention windows, eligible terminal/published data, audit/history
  handling, batch bounds, and the required deduplication/reconciliation horizon.
- Establish initial throughput, p95/p99 claim latency, failover, queue-age, and
  recovery SLOs, including provider-start slot utilization and gap bounds.

Exit criteria: approved semantics, configuration schema, load profile, and
out-of-scope list. Do not start implementation with ambiguous WDRR behavior.

## Milestone 1 — crate foundation and domain contracts

- Add typed IDs for namespace, tenant, provider, effective user, job, lease,
  scheduler fence, queue weight, quantum, and cost.
- Define versioned `NewJob`, `ClaimedJob`, `JobOutcome`, `RetryPolicy`, and
  `SchedulerConfig` contracts.
- Keep `ClaimedJob` prestart, with the previous authorized-attempt count and
  handoff deadline; pass a distinct `StartedAttempt` to the handler only after
  the fenced attempt-start commit.
- Define positive, independent provider start-interval and maximum in-flight
  values without choosing deployment defaults.
- Validate positive unstarted-claim capacity and a handoff/request/margin
  budget against the initial job lease without choosing deployment defaults.
- Define a positive scoped-user start interval with the same precision as the
  provider interval, independent of the user-rate key scope.
- Define compact versioned payloads or opaque payload references, with size and
  sensitive-data limits.
- Define repository, worker-handler, clock, and outbox traits.
- Add structured errors, `tracing` spans, feature flags, and configuration
  validation.
- Establish local PostgreSQL integration tests with containers.

Exit criteria: reviewed public contracts compile, config is validated, and the
generic core has no application-domain dependencies.

## Milestone 2 — durable schema and admission

- Create partition state, user-queue state, global user-rate state, jobs,
  capacity, scheduler-audit, and transactional-outbox tables.
- Add constraints for valid state, positive bounded WDRR values, FIFO sequences,
  lease fields, and counter safety.
- Add partial indexes for active heads, lease recovery, expiry, outbox backlog,
  and operational queue lookup.
- Implement deterministic idempotent admission and transactional
  user/provider/global quotas.
- Resolve effective user identity before the hot transaction.
- Persist queue configuration: modes, weight, user rate, provider rate,
  concurrency, and limits.
- Add read-only partition summaries and user-queue inspection queries.
- Persist `application_reference`, business expiry, and lifecycle correlation
  fields required for idempotent application-side automation.

Exit criteria: concurrent admission tests prove no duplicate sequences or quota
growth; representative query plans are captured. A
[synthetic sparse/dense baseline](../crates/wdrr-scheduler-postgres/benchmarks/README.md)
exists for current admission and inspection reads, but representative workload
validation remains open pending the Milestone 0 load profile.

## Milestone 3 — strict WDRR claim engine

The [explicit admission transaction retry integration](0090-bounded-admission-transaction-retry.md)
now retains SQLSTATE privately and retries only known-abort serialization/deadlock
errors under application-selected attempt/backoff/jitter limits. Legacy admission
construction remains single-attempt; domain refusals, connection/protocol errors
and unknown commit outcomes are not retried. Five new PostgreSQL tests cover
injected eligible/noneligible states, exhaustion, same-input/conflicting repeats,
dropped backoff, policy/deadline revalidation and an engine-generated SERIALIZABLE
conflict with exact committed FIFO/counters. Actual deadlock-cycle coverage is
not claimed by the injected `40P01` case. Those five tests, existing admission and
nine retention tests passed (15 PostgreSQL checks total), plus classification unit
and wiring doctest. Workspace all-target/all-feature compilation and Clippy,
formatting, changed links and implementation hooks passed. Other durable writer
integrations, wake hints and deployment acceptance remain open. The
[requirement inventory](implementation-status.md) now maps all 67 Milestone 0–7
items, eight exit criteria and eight invariants without waiving missing work or
application-owned gates.

The [fenced dispatch transaction retry package](0091-fenced-dispatch-transaction-retry.md)
now extends explicit known-abort retry to coordinator acquire/renew, bounded
preparation and claim, with one private retry loop shared with admission. Renewal
retains its fence; preparation reloads credit/cursor within the original budget;
claim retains candidate/worker/token and rechecks every normal gate. Ten new
PostgreSQL cases cover injected aborts, exact rollback/once-only state, exhaustion,
nonretryable and legacy behavior, takeover/hold/pause revalidation, dropped
backoff and the specific duplicate-token error. Existing coordinator/ring/claim/
capacity regressions passed (18 PostgreSQL checks including those ten), as did
19 runtime dispatch/oracle/pool checks (16 PostgreSQL scenarios and three unit
checks). Admission's five conflict tests and classification unit check passed
for the shared-loop extraction. Workspace all-target/all-feature compilation,
Clippy, doctests, formatting, changed links and implementation hooks passed.
Dispatch SQLSTATE injection is not engine deadlock-cycle evidence; the shared
loop's actual engine serialization fixture is admission's. Attempt-start,
lifecycle/control/publication/maintenance retry integrations and remaining
roadmap acceptance stay open. No schema or HTTP contract changed.

PostgreSQL [coordinator lease acquisition and renewal](0026-postgres-coordinator-lease.md)
and [bounded ring preparation](0027-fenced-ring-preparation.md) are
implemented. The [fenced claim transaction](0028-fenced-postgres-claim.md)
consumes a prepared head and reserves an unstarted lease. The bounded
[partition dispatch step](0045-partition-dispatch-step.md) joins these
transactions for one opportunity. The sequential
[partition runner](0046-sequential-partition-runner.md) polls and executes one
worker lane; wake hints and a bundled multi-partition process remain open.
The [recovery runner](0047-continuous-recovery-runner.md) now polls the bounded
lease and expiry adapters. Wake hints remain open.

- Implement database-backed partition coordinator leases with owner ID,
  expiration, renewal, and monotonic fencing.
- Implement a persisted active-queue ring/cursor and bounded WDRR traversal.
- Persist quantum addition and deficit caps in fenced bounded preparation;
  persist job-cost deduction, cursor movement, and turn advancement with the
  lease in a separate fenced claim transaction. Both serialize on the
  partition row and revalidate authority.
- Reserve provider concurrency at claim without charging a start-rate slot;
  bound unstarted leases under the accepted handoff policy and persist their
  nonrenewable deadlines.
- Create fenced job leases and return wake-up hints when no job is claimable.
- Handle deadlock retries with bounded jitter; use PostgreSQL server time for
  all ordering and expiry decisions.
- Add a deterministic reference model and property tests for WDRR share, FIFO,
  rate, and deficit invariants. The pure engine, small-ring tests and selected
  durable comparisons in [0085](0085-durable-dispatch-validation.md) and the
  generated/concurrent/cache cases mapped in 0110 cover the named library
  properties. Representative workload/stress acceptance stays deferred under 0094.

Exit criteria: concurrent multi-replica tests show one active coordinator per
partition, no duplicate leases, exact strict-mode behavior, and no
concurrency violation. Actual start-rate enforcement is a Milestone 4 worker
exit criterion.

The [durable dispatch validation package](0085-durable-dispatch-validation.md)
now compares committed PostgreSQL job order, FIFO heads, deficit/funded visits and
queue/partition/global counters with an independent arithmetic oracle. It covers
weighted, over-quantum and mixed per-queue costs across scan budgets one and four,
with hand-checked prefixes anchoring the oracle. Integrated cases preserve earned
credit behind held/retry/leased heads, refuse capacity without speculative debit,
check competing coordinators and takeover while a current-token job completes,
and race tenant-user attempt authorization across two provider partitions. The
coordinator race permits documented partition-lock deferrals before bounded
progress by the recorded owner; it does not assume an immediate claim.

All ten checks passed, including eight real PostgreSQL scenarios. The default
matrix completed 168 jobs and the larger 48-job-per-queue matrix completed 672,
matching the oracle after each completion. Seeded unequal FIFO coverage added
eight cases with 145 completions (seed 24301) and sixteen cases with 293
completions (seed 98765), across scan budgets 1–4. Two channel-gated real
ClaimWorker scenarios each completed seven jobs, reaching three simultaneous
handlers and deliberately reordering completion while preserving FIFO, counters,
capacity and another ready user’s progress. Thirty-two relevant existing pure
WDRR, ring, claim, attempt-start, ClaimWorker, dispatch and partition-runner checks
passed, along with workspace all-target Clippy/compilation, formatting and changed Markdown
links. The [PostgreSQL 17.11 captures](../crates/wdrr-scheduler-runtime/benchmarks/README.md)
separate whole claim search (including Continue results) from successful dispatch
calls and durable start/completion timings. Workflow time includes invariant
queries. Controlled overlapping handlers verify lifecycle behavior without
measuring provider network calls or production worker-pool throughput.
The larger-ring extension additionally completed 220 jobs across 8- and 32-user
populations under scan budgets one and four. Both budgets produced identical
claim traces matching the independent oracle, including 11 and 39 completions
after all short queues drained. The full nine-check dispatch suite, workspace
all-target Clippy, formatting and changed Markdown links passed for this
extension; the new capture records PostgreSQL 17.11 synthetic observations.
The reactivation extension completed 72 jobs across three drain/refill waves per
scan budget. New admission for existing users preserved weights without policy
rewrites, continued FIFO sequences and reset empty credit, while each wave matched
the independent oracle and cumulative terminal/outbox counts. Full claim traces
agreed across budgets one and four. All ten dispatch checks, workspace all-target
Clippy, formatting and changed Markdown links passed for this extension. Its
PostgreSQL 17.11 capture covers sequential refill, not concurrent admission.
The concurrent-admission extension completed eighteen jobs across scan budgets
one and four, including leased-head appends, a new user and drained-user refill
while real handlers remained active and admissions raced a worker completion.
Both arriving users progressed before the original leased head was released.
Assertions verified continued FIFO sequences, one leased head per user, exact
queue/partition/global counters, three-handler capacity, empty credit reset and
one successful attempt/outbox intent per job. All eleven dispatch checks passed
on PostgreSQL 17.11, plus workspace all-target Clippy, formatting and changed
Markdown links. The standalone capture records controlled overlap; it does not
force both transaction lock orders or establish sustained-load performance.
The same-queue boundary extension completed thirty jobs in six fresh partitions,
repeating three successor admissions per schedule with admission-first,
completion-first and concurrent polling under scan budgets one and four. Another
user remained leased while each successor reached its handler. Checks verified
intermediate empty credit reset, retained weight, continued head/allocator
sequences, exact counters and one successful attempt/outbox intent per job.
All twelve dispatch checks passed on PostgreSQL 17.11, plus workspace all-target
Clippy, formatting, changed Markdown links and implementation commit hooks.
Ordered controls exercise both boundary states; concurrent polling does not force
both transaction lock acquisition orders. The capture adds correctness evidence,
without sustained-load or production fairness conclusions.
The bounded producer/worker load extension adds independent paced producers,
one durable dispatch lane and bounded delayed ClaimWorker futures, with eight
outstanding jobs per producer and an explicit first-handler startup handshake.
Each fresh database has 128 registered empty queues; sparse/dense populations
exercise different eligible parallelism with deterministic mixed costs. A
read-only one-statement observer checks committed queue heads/counts, partition
reservations and global capacity while work runs. Final checks verify every
job identity/payload/sequence and one success/outbox intent per job. Numeric
observations include admission/dispatch/worker latency, sampled lock rows/ages
and pool occupancy, with a held-lock calibration. The
[load notes](../crates/wdrr-scheduler-runtime/benchmarks/dispatch_load.md)
state bounds, commands, timing and sampling limitations. This remains finite
backpressured demand followed by draining, rather than steady-state or production
throughput acceptance; no runtime API, schema, HTTP or dependency changes result.
Default and larger PostgreSQL 17.11 captures completed 4,608 workload jobs across
four fresh profiles, with 15,411 sampled state checks and no invariant failures.
The default sparse/dense profiles reached two/four overlapping handlers; the
larger profiles completed 2,048 jobs each and reached four/six. All three load
suite checks (input bounds/FIFO inputs, default workload, lock/pool calibration)
and the twelve existing dispatch regression checks passed, as did workspace
all-target Clippy, formatting, changed Markdown links and implementation hooks.
The larger workload also passed separately; capture samples are single trials,
not statistical evidence or a substitute for deployment-specific acceptance.
The repeated-load extension now defaults to two trials (bounded to one through
four), alternating sparse/dense order and retaining fresh databases and full
checks for every profile. Each numeric distribution/observation identifies its
trial, position and profile; individual quantiles are retained without pooling.
A unit check verifies trial bounds and schedule without environment mutation.
Repeated baseline and constrained pool/worker/handler captures completed 2,048
jobs across eight fresh profiles on PostgreSQL 17.11, with 10,097 invariant
samples and no failures. The four-check default suite and separate constrained
repeated workload passed, plus workspace all-target Clippy, formatting, changed
Markdown links and implementation hooks. Combined configuration changes do not
isolate individual parameter effects; repeated finite trials do not establish
statistical significance, steady-state capacity or production SLO acceptance.
The registered-population extension makes empty-queue cardinality independently
configurable from 32 through 2,048 (default 128), preserving active demand and
job inputs. Complete inactive queue row snapshots must remain identical after
the workload, while job/seed/outbox and FIFO sequence accounting stays exact.
Setup timing and registered population accompany each capture. Repeated 128- and
1,024-queue configurations completed 2,048 workload jobs across eight fresh
PostgreSQL 17.11 profiles, with 5,677 passing invariant samples and 4,536 unchanged
inactive queue row comparisons. The four-check default suite, larger population
workload, workspace all-target Clippy, formatting, changed Markdown links and
implementation hooks passed. Larger observer scans and terminal seed history
remain explicit confounders; these captures do not isolate index lookup cost,
prove asymptotic traversal bounds or establish deployment-scale SLOs.
These finite bounded-ring observations do not close representative-load, numeric
fairness/SLO, provider-slot utilization or deployment acceptance. Production code,
schema, dependencies and HTTP contracts are unchanged; no live API workflow layer
was required. Hosted CI remains separate from the local verification record.

## Milestone 4 — worker lifecycle and reliability

The opt-in [bounded partition pool](0087-main-implementation-completion.md) now
supervises a fixed nonempty collection of existing runner lanes. Distinct worker
identities are required; lanes sharing a partition can share a coordinator owner.
Normal stop and lane errors signal all siblings and drain their existing work
before returning, preserving the sequential runner and durable fencing paths.
Four supervisor tests and all four partition-runner tests passed, including three
real PostgreSQL scenarios. The new barrier scenario requires two started workers
to overlap and verifies shutdown retains both terminal outbox intents and clears
reservations. Runtime all-target Clippy and formatting pass. Broader pool FIFO,
capacity and real-adapter error-drain cases remain open under 0087; this evidence
does not close Milestone 4 or the full implementation checklist.

The expanded pool regression now runs four worker lanes against two permits and
two three-job FIFOs. It exposed a local dispatch contention stall before any
handler entry. Per-partition pool mutexes now serialize acquisition, preparation
and claim while workers execute concurrently outside those mutexes. The expanded
scenario verifies FIFO predecessors/current heads at handler entry, three pairs
of overlapping handlers, bounded reservations and exact final queue/global state.
All four supervisor tests and four runner tests (three PostgreSQL scenarios)
passed, with runtime all-target Clippy, formatting, changed documentation links
and implementation hooks. Real-adapter error draining and cross-partition
independence remain open; no production throughput conclusion follows.

The pool validation package now also covers real completion rollback and
cross-partition independence. A fixture outbox trigger rejects one completion
while a sibling handler stays blocked; the pool drains that sibling, returns the
storage error, preserves the failed started lease and leaves four successors
untouched. Original-attempt completion/replay after removing the trigger returns
one stable receipt without another handler call. A separate writer-lock scenario
observes the first partition's coordinator actually waiting in PostgreSQL while
the other partition commits; shutdown before writer release preserves the delayed
job without an attempt or lease. Exact partition/global counters and outbox totals
are checked. All four supervisor and six runner tests passed (five PostgreSQL
scenarios), with runtime all-target Clippy, formatting, documentation links and
implementation hooks. The bounded orchestration acceptance item in 0087 is
complete; remaining implementation and deployment criteria stay open.

The [bounded jittered backoff package](0089-jittered-retry-backoff.md) now adds
core `RetryBackoff` and opt-in runtime `BackoffDecisions`. Explicit ceilings round
up to microseconds and saturate safely; caller-owned fractions select equal
jitter without installing randomness or deployment defaults. Event construction,
attempt budgets, provider-result classification and PostgreSQL deadline/lease
checks retain their existing owners. All 101 core tests passed, plus the adapter
delegation test, all 15 real PostgreSQL worker tests and the wiring doctest.
New live cases bound durable readiness by database timestamps for both jitter
endpoints and verify exact FIFO/counters; exhausted budgets do not sample, while
an over-deadline delay leaves the started lease for recovery. Workspace all-target
all-feature compilation/Clippy, formatting, changed links and implementation
hooks passed. No schema or HTTP contract changed. Recovery batch delay selection,
transaction-deadlock retry and deployment-specific numeric acceptance remain open.

The [worker handoff transaction retry package](0092-worker-handoff-transaction-retry.md)
now adds explicit known-abort retry to attempt start, unstarted decline and
started lease renewal. Starts commit one marker/rate pair before handler
execution; decline releases/refunds/audits once; renewal retains the stored
maximum lifetime. Original tokens and all normal gates are revalidated after
backoff. Nine new PostgreSQL cases cover rollback/exhaustion/nonretryable/legacy
behavior, dropped waits, changed start gates, cancellation/start/release races,
and completion/expiry during renewal. A real ClaimWorker scenario verifies one
handler call after committed retry and zero calls after exhaustion. The full
selected PostgreSQL run passed 29 checks plus the classification unit test;
25 feature-enabled runtime worker/recovery/pool/tracing checks also passed
(including 22 PostgreSQL scenarios). Workspace all-target/all-feature compilation,
Clippy, doctests, formatting, changed links and implementation hooks passed.
Injected worker SQLSTATEs are not engine deadlock-cycle or unknown-commit proof.
Application operation budgets must cover database/backoff waits; handler_timeout
starts only after authorization. Completion/job retry and other lifecycle,
control, publication and retention retry integrations remain open. No schema or
HTTP contract changed.

The [worker outcome transaction retry package](0093-worker-outcome-transaction-retry.md)
now adds explicit known-abort retry to terminal success/failure/started-cancellation
completion and live retry scheduling. Terminal requests retain attempt/event
inputs and atomic receipt/FIFO/counter/outbox/audit state; live retry retains the
job budget/delay and computes readiness from fresh database time without changing
pending quotas, FIFO/credit or rate slots. Six new PostgreSQL cases cover exact
rollback/replay, exhaustion/nonretryable/legacy/domain failures and competing
cancellation/completion/expiry/deadline races. Two runtime scenarios prove one
handler result and one application delay selection through retries/exhaustion.
The selected PostgreSQL run passed 22 checks plus classification unit coverage;
32 feature-enabled worker/resilience/pool/recovery/tracing checks passed (29
PostgreSQL scenarios and three ordinary checks), including committed response
suppression and interrupted completion replay. Workspace all-target/all-feature
compilation/Clippy, doctests, formatting, changed links and hooks passed. These
are functional fixtures, not wire/deadlock-cycle or performance acceptance. Load
execution remains deferred under 0094. Other lifecycle/reaper/control/publication/
retention retry integrations remain open; no schema or HTTP contract changed.

The [application lifecycle transaction retry package](0095-application-lifecycle-transaction-retry.md)
adds explicit known-abort retry to scoped/unscoped cancellation and per-candidate
expiry. Cancellation preserves started requests and terminal receipts across
aborts; expiry revalidates identity/state/deadline without replaying whole passes.
Eight new PostgreSQL tests cover pending/retry/unstarted/started cancellation,
receipt replay, exact snapshots on exhaustion/nonretryable/legacy/domain/scope
refusals, drop and competing transitions, and global/partition second-candidate
failure preserving the first commit. Fixture marker/deadline changes exercise
revalidation, not production start/claim or deadline-extension APIs.
The selected expiry/cancellation/scoped/shared-loop/outcome suites passed 32
PostgreSQL tests plus the classification unit test. Runtime recovery passed its
PostgreSQL scenario and settings unit test; management lifecycle passed nine
PostgreSQL cases, including scope change during writer-lock waits. Workspace
all-target/all-feature check and Clippy, two doctests, formatting, changed local
Markdown links and hooks passed. No schema or HTTP contract changed. Dedicated
`retention_load_postgres` and `dispatch_load_postgres` were not executed; load
acceptance remains deferred under 0094. Other reaper/control/publication/retention
retry integrations and remaining main implementation requirements stay open.

The [lifecycle recovery retry package](0096-lifecycle-recovery-transaction-retry.md)
now adds explicit per-candidate known-abort retry to handoff, started retry,
exhausted budget, insufficient window, leased expiry and leased cancellation.
Original tokens/reasons/events and fresh locked checks preserve exact refund,
readiness, FIFO/capacity, version, outbox and audit. Discovery remains single-attempt;
earlier candidates/categories survive later errors. Twelve new PostgreSQL tests
cover rollback/exhaustion/nonretryable/legacy/domain/drop, token/time/reason races,
started/unstarted reservation release and second-candidate failure. A configured
RecoveryRunner case verifies category retry/exhaustion and later completion without
replaying earlier category commits. Fixture SQL controls exercise revalidation,
not production authority or deadline-extension commands.
The selected direct/shared-loop suites passed 31 PostgreSQL checks plus the
classification unit test. Feature-enabled runtime recovery, concurrent resilience,
pool and management recovery drills passed 18 PostgreSQL scenarios and two
ordinary checks. Default runtime recovery test compilation/settings, workspace
all-target/all-feature check and Clippy, two doctests, formatting, changed local
Markdown links and hooks passed. Dedicated `retention_load_postgres` and
`dispatch_load_postgres` were not executed; load acceptance stays deferred under
0094. Injected SQLSTATEs and response suppression are not engine deadlock-cycle,
wire-commit-loss or deployment failover acceptance. Control/publication/retention
retry integrations and remaining main implementation inventory stay open.

The [publication and retention retry package](0097-publication-retention-transaction-retry.md)
adds explicit known-abort retry to independent outbox claim/ack writes and whole
atomic bounded retention passes. Publisher I/O stays outside both outbox loops;
ack retains delivery/generation and rechecks expiry/takeover. Retention keeps the
original command while refreshing time/discovery/blockers, with all scrub/digest/
audit writes committed together and only final committed counts/cursor returned.
Ten new PostgreSQL tests cover one publisher call, rollback/exhaustion/nonretryable/
legacy/domain/drop, takeover/expiry, multi-record atomicity, admission digest
replay, competing/locked/new blockers and fresh age cutoff for both classes.
Two actual runtime composition scenarios verify one publisher invocation through
shutdown and one committed retention report with the other class disabled.
The selected publication/retention/shared-loop suites passed 26 PostgreSQL cases
plus the classification unit test. Feature-enabled runtime outbox/retention and
management recovery drills passed ten PostgreSQL scenarios and five ordinary
checks; default runtime compilation and the same five ordinary checks also passed.
Workspace all-target/all-feature check and Clippy, two doctests, formatting,
changed local Markdown links and hooks passed. No schema or HTTP artifacts
changed. Dedicated `retention_load_postgres` and `dispatch_load_postgres` were not
executed; load/storage acceptance remains deferred under 0094. Injected SQLSTATEs
do not prove engine deadlock cycles or ambiguous wire commits. Administrative
writer retry integration and remaining main implementation inventory stay open.

The [queue and partition mode retry package](0098-queue-mode-control-transaction-retry.md)
adds explicit known-abort retry to hold/release, weight increase/decrease,
pause/resume and drain/resume. Original desired values and actor/reason survive
retries; fresh partition/queue locks revalidate current state, weight maximum and
mode exclusions. Eight new PostgreSQL cases cover one committed audit, exact
scheduling snapshots with live leases/earned credit/rates, exhaustion/nonretryable/
legacy/drop, missing/refused/no-op outcomes and competing setter races. Different
committed values are audited as the actual before value after backoff; aborted
attempts leave no audit or scheduling change.
The selected queue/mode/direct-policy/shared-loop suites passed 25 PostgreSQL
checks plus the classification unit test. Authenticated management passed three
PostgreSQL scenarios and four ordinary HTTP checks, preserving audit identity,
no-ops/conflicts, rejected mutations and read/error behavior. Workspace all-target/
all-feature check and Clippy, two doctests, formatting, changed local Markdown
links and hooks passed. No core port, schema or HTTP artifacts changed. Dedicated
`retention_load_postgres` and `dispatch_load_postgres` were not executed; load
validation remains deferred under 0094. Injected SQLSTATE fixtures are not engine
deadlock-cycle or ambiguous wire-commit proof. Versioned provider policy, retry
wake, provisioning/repair retries and remaining implementation inventory stay open.

The [provider policy retry package](0099-provider-policy-transaction-retry.md)
adds explicit known-abort retry to versioned provider rate, concurrency and
unstarted-capacity setters. Current anchors/slots, limits, reservations and
versions are reloaded under the partition lock with original desired values and
audit identity. Eight new PostgreSQL cases cover conservative/fresh rate slots,
authorized start during backoff, preserved live reservations above a decreased
ceiling, actual before/after audit, current cross-policy/usage gates and exact
rollback through exhaustion/nonretryable/legacy/domain/drop/version races. Extra
reservation rows are fixture controls; they do not establish production claim
authority. Read-only policy inspection remains unchanged.
The selected direct policy/rate/cap/claim/start/shared-loop run passed 32 PostgreSQL
checks plus the classification unit test; the new retry binaries passed eight
PostgreSQL cases. Authenticated management passed three PostgreSQL scenarios and
four ordinary OpenAPI/constructor checks, including deterministic committed spec
matching. Workspace all-target/all-feature check and Clippy, two doctests,
formatting, changed local Markdown links and hooks passed. No core port, schema
or HTTP artifacts changed. Dedicated `retention_load_postgres` and
`dispatch_load_postgres` were not executed; load validation stays deferred under
0094. Injected SQLSTATEs are not engine deadlock-cycle or ambiguous wire-commit
proof. Retry wake, provisioning/repair retries and remaining inventory stay open.

The [retry-wake and provisioning retry package](0100-retry-wake-provisioning-transaction-retry.md)
adds explicit known-abort retry to exact-scope observed-version wake and create-
only partition/global provisioning. Wake retains expected version/scope, reloads
current head/state/deadline and commits only fresh readiness/audit. Setup retains
original validated configuration/actor with atomic creation/audit and matching/
conflicting creator outcomes, never overwriting current runtime state. Six new
PostgreSQL cases cover fresh-time/gate preservation, exact rollback on exhaustion/
nonretryable/legacy/drop, actor validation before closed-pool access, competing
creators preserving admitted jobs/pause/coordinator state, and actual wake/claim/
cancellation races. Metadata scope/ordinal fixture edits test guards rather than
representing supported identity/FIFO rewrite APIs.
The wake/new-provisioning binaries passed 12 PostgreSQL checks. Selected existing
scoped wake/flow/setup/shared-loop regressions passed 14 PostgreSQL scenarios and
three ordinary classifier/configuration checks. Management passed three scoped
wake PostgreSQL scenarios and four ordinary contract/profile checks. Workspace
all-target/all-feature check and Clippy, two doctests, formatting, changed local
Markdown links and hooks passed. No core port, schema or HTTP artifacts changed.
Dedicated `retention_load_postgres` and `dispatch_load_postgres` were not executed;
load validation stays deferred under 0094. Injected SQLSTATEs are not engine
deadlock-cycle or ambiguous wire-commit proof. Audited repair retry integration
and remaining main inventory requirements stay open.

The [audited repair retry package and writer coverage audit](0101-audited-repair-transaction-retry.md)
adds explicit known-abort retry to head-only, atomic queue, partition and global
repair. Every attempt reacquires the correct writer locks and recounts with the
original verification budget. Actual correction/audit is atomic; head-change and
count-only credit rules, incomplete/over-policy/count-mismatch/allocator refusals,
no-ops and other scopes are preserved. Eight new PostgreSQL cases cover exact
rollback through exhaustion/nonretryable/legacy/drop, actual changed drift,
current policy and fresh membership after competing repair plus real admission.
Fixture corruption is not a supported mutation API.
The new repair binaries passed eight PostgreSQL cases; selected existing repair/
reconciliation/shared-loop regressions passed 26 PostgreSQL scenarios plus the
classification unit test. Management repair/reconciliation passed nine PostgreSQL
scenarios and eleven ordinary HTTP checks. Workspace all-target/all-feature check
and Clippy, two doctests, formatting, changed local Markdown links and hooks
passed.
The source audit at `e3e41c2` traces all 31 current writer/recovery modules from
public entries to explicit loops or configured delegated writers, checks private
SQLSTATE preservation and records per-candidate, separate publication and atomic
maintenance boundaries. Read-only observation, bounded recovery/expiry discovery
and migration tooling are explicit exclusions; legacy constructors stay single-
attempt. M3.06 library implementation is now present. No core port, schema or HTTP
artifacts changed. Dedicated `retention_load_postgres` and `dispatch_load_postgres`
were not executed; load execution remains deferred under 0094. Injected SQLSTATEs
are not engine deadlock-cycle or ambiguous wire-commit proof. Other main inventory,
final functional verification and deployment acceptance remain open.

The [fenced attempt-start adapter](0029-fenced-attempt-start.md) records the
attempt marker and advances provider and scoped-user rate slots. The
[prestart decline adapter](0030-prestart-decline.md) releases an unstarted
claim and refunds bounded credit. The [handoff reaper](0031-unstarted-handoff-recovery.md)
recovers expired unstarted claims. [Post-start renewal](0032-post-start-lease-renewal.md)
is bounded by the claim-time maximum. [Successful completion](0033-success-completion-outbox.md)
advances the FIFO and commits one outbox event. [Terminal failure](0034-terminal-failure-completion.md)
uses the same fenced transition. A sequential
[claim/worker loop](0046-sequential-partition-runner.md) is implemented;
its [shutdown handoff](0054-shutdown-after-claim.md) declines an unstarted
claim when the stop signal is observed after dispatch. Applications select retry ceilings and jitter sources through the supported
backoff adapter or their existing callback. The
[started cancellation acknowledgement](0051-started-cancellation-acknowledgement.md)
terminalizes a requested job after a non-success handler result under its
current lease; confirmed success wins. The
[prompt unstarted cancellation](0050-prompt-unstarted-cancellation.md)
terminalizes a leased job before its attempt marker commits. The
[unleased expiry reaper](0036-unleased-expiry.md) terminalizes due pending and
retry-wait jobs without crossing an active worker lease.
The [outbox dispatch adapter](0035-fenced-outbox-publication.md) provides
durable one-event claim, publication, and acknowledgement.
The [outbox runtime](0043-outbox-runner.md) continuously polls this adapter
with a bounded dispatch timeout and a shutdown signal.
The [recovery runtime](0047-continuous-recovery-runner.md) polls bounded
lease and expiry transitions with reason-specific application events.
The [started-lease retry reaper](0037-started-lease-retry-recovery.md) releases
expired started reservations when another attempt fits the budget and deadline.
The [insufficient-window reaper](0048-insufficient-retry-window-recovery.md)
terminalizes expired started leases when the chosen retry delay no longer fits
before the business deadline.
The [audited queue hold](0049-audited-user-queue-hold.md) blocks and releases
one user FIFO without changing its pending quota or job order.
The [bounded queue reconciliation check](0052-bounded-queue-reconciliation.md)
now detects one FIFO's head or pending-count drift without a full queue scan;
the [partition reconciliation check](0055-bounded-partition-reconciliation.md)
now compares one partition's pending and lease counters with a capped sample.
The [global capacity check](0056-bounded-global-capacity-reconciliation.md)
compares the singleton pending counter with a capped sample across partitions.
The [scoped head repair](0053-scoped-fifo-head-repair.md)
now corrects a drifted FIFO head when a locked, bounded check proves its
pending count is exact. The [audited counter repair](0057-scoped-counter-repair.md)
now corrects one partition's pending and lease counters or global pending
capacity after an exact bounded recount under normal writer locks. Counts
above policy limits and incomplete samples are refused. The
[atomic user-queue repair](0058-atomic-user-queue-repair.md) now corrects a
queue pending count and FIFO head together after a bounded exact recount under
partition and queue locks. It handles empty queues, preserves credit on
counter-only corrections, and audits before/after values atomically. Broader
reconciliation remains open. Quarantine/release remains optional; retention now
has the bounded payload-scrubbing capability in
[0084](0084-bounded-payload-retention.md), retaining identity/history and audit.
The [worker retry adapter](0042-worker-retry.md) releases a live started lease
after a retryable result while preserving the FIFO head.
The [single-claim runtime worker](0044-claimed-job-execution.md) performs
fenced attempt start, bounded handler execution, and durable result handling.
It preserves a cancellation-requested lease during prompt decline.
The [exhausted-lease reaper](0038-exhausted-started-lease-recovery.md) fails
expired started attempts whose budget is spent, with FIFO, counters, and outbox
in one transaction.
The [leased-deadline reaper](0039-leased-deadline-expiry.md) expires jobs after
both their business deadline and worker lease, including unstarted claims.
The [application expiry commands](0059-application-and-partition-expiry.md)
now expire a due unleased job by ID or a bounded set within one partition.
They record caller actor and reason and share the existing atomic expiry
transaction. Per-job retries return the original delivery; scoped passes
commit each candidate independently and can resume after partial progress.
Leased jobs still require lease-safe recovery. Quarantine/release remains optional;
retention now has bounded payload scrubbing under 0084, with retained
identity/history and audit.
The [application cancellation adapter](0040-application-cancellation-request.md)
terminalizes unleased and unstarted leased jobs and marks started leases for
safe later recovery.
The [leased cancellation reaper](0041-leased-cancellation-recovery.md) makes
remaining requests terminal after the worker lease expires.

- Implement attempt-start fencing, atomic provider/scoped-user rate
  authorization, prompt prestart decline with bounded WDRR cost refund,
  handoff expiry recovery, provider idempotency-key propagation, and bounded
  post-start lease renewal.
- Implement success, terminal failure, retry with jittered backoff,
  cancellation, expiry, and expired-lease recovery.
- Advance FIFO heads and adjust counters exactly once on every terminal path.
- Insert outcome commands/events into the transactional outbox in the same
  terminal transaction.
- Implement outbox publication and durable acknowledgement through the
  `OutboxPublisher` boundary, with deterministic delivery IDs and idempotent
  consumer guidance; no message transport is bundled with the core.
- Implement bounded head/counter reconciliation and scoped repair commands.
- Implement application-issued idempotent cancellation and expiry alongside the
  scheduler deadline reaper.
- Implement policy-driven bounded retention and safe cleanup/scrubbing for eligible
  terminal jobs/payloads and published outbox history, with explicit audit/history
  treatment. Preserve active/leased work, unpublished intent, and required
  idempotency/publication/reconciliation records; define deletion/FK ordering
  and deduplication horizons before removing terminal job identities.
- Retain supported audited queue hold/release. Job-sideline quarantine and
  successor release remain outside current milestone acceptance under
  [0083](0083-required-retention-optional-quarantine.md).

Exit criteria: fault injection covers crashes before/after provider calls,
lease takeover, duplicate completion, outbox-publisher outage, and database
outage. Multi-replica attempt-start tests prove provider and scoped-user
rate ceilings under contention and policy changes. Retention/cleanup tests must
prove bounded maintenance and preservation of active work, unpublished intent,
and promised idempotency/history guarantees under concurrent normal writers.

Due retry resumption is now corrected through the normal fenced preparation
and claim path, as described in [0063](0063-due-retry-resumption.md). A due
`retry_wait` head no longer needs manual promotion to pending; future retries
remain blocked and new attempt start retains its normal rate/token checks.

The [bounded payload retention capability](0084-bounded-payload-retention.md)
now provides an opt-in global core port, audited PostgreSQL passes and a stoppable
runtime. Separate application-configured windows scrub eligible terminal job
payloads/references and published event bodies. Job identity, immutable/lifecycle
metadata, delivery history and audit remain indefinitely; admission compares
SHA-256 content digests after scrubbing and exact other immutable fields. The
migration records terminal time for existing lifecycle writers and conservatively
anchors existing terminal jobs at migration time. Indexed timestamp/ID prefixes
limit examined candidates before blocker checks; independent cursors continue
past locked/unpublished work and restart sweeps. Cleanup preserves active/leased
work, unpublished intent, FIFO, counters, credit, rates and stable repeat lifecycle
results. Each scrub and actor/reason/window/size audit commit atomically; dropped
or failed passes can be replayed safely. The runtime alternates enabled classes,
always delays between passes, and bounds shutdown through a configured timeout.
The [retention runbook](operations/retention.md) documents wiring, upgrade order,
indefinite metadata retention, external-object/backup boundaries and load checks.

Fifteen added tests cover core contracts, nine real PostgreSQL maintenance/schema
scenarios, and runtime orchestration. A 20,000-job/20,000-event synthetic history
confirms deep generic-plan pages use timestamp/ID index bounds and return only the
requested three candidates. Across the workspace run and complete runtime rerun,
all 362 distinct tests passed with no ignored tests left unexecuted. The first
workspace run passed 352 tests before the existing outbox retry runner test
observed claim generation 3 instead of its expected 2 (publication succeeded).
The unchanged test passed in the complete runtime rerun, which passed all 26
tests. This transient timing failure remains recorded rather than described as
an uninterrupted green run. Workspace compilation, Clippy, formatting, doctests,
generated OpenAPI/collection drift checks and changed Markdown links passed.
Contract, PostgreSQL and runtime commits passed their applicable commit hooks.
No HTTP contracts changed, so a separate live HTTP workflow commit was unnecessary.
Hosted CI and representative maintenance-under-load, storage/vacuum and deployment
restore/erasure validation remain separate. This implements payload scrubbing;
physical row deletion, metadata archival and audit pruning are not supplied.
Other milestone exit criteria remain open; quarantine remains optional.

The same retention branch now adds a [configurable concurrent off/on harness](../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md)
using independent fresh PostgreSQL containers. Real admission, immediate identical
admission retries, cancellation and outbox publication run alongside bounded
maintenance with a separate connection pool. Protected snapshots and final checks
verify active/leased work, unpublished/live-claim delivery content, earned credit,
shared/provider rates, exact FIFO/counters, retained history, stable repeat results
and once-only audit. Returned removed bytes reconcile with queried content changes.
Operation distributions separate concurrent passes from final cleanup; captures
also report cluster WAL and scheduler relation sizes with explicit limitations.

Both the 64-new/128-history and 512-new/2,048-history synthetic profiles passed
on PostgreSQL 17.11. Enabled profiles scrubbed 385 and 5,121 records respectively,
with matching audits and content accounting. Nine existing retention safety tests,
all-target compilation through workspace Clippy, formatting and changed Markdown
links passed. No production code, schema or HTTP contracts changed. These are
single fixed-order trials with compressible synthetic content, not production
latency thresholds or causal performance comparisons. Representative profiles,
direct lock/pool wait attribution, long-running vacuum/storage behavior and
deployment acceptance remain open. The default small comparison joins the ignored
PostgreSQL suite; larger bounded profiles are explicit commands.

The [extended retention validation](../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md#extended-validation-captures)
now adds deterministic low/high/mixed entropy, repeated trials with alternating
off/on order, configurable producer pacing and bounded post-cleanup observation.
Test-only SQLx tracing records actual pool acquisition events separately from
end-to-end operation latency. A dedicated bounded observer reports sampled
PostgreSQL lock-wait ages by role, with lower-bound and truncation semantics;
calibration distinguishes a held pool connection from a held database row lock.
Acquisition includes connection creation/validation, not only queueing, and sampled
waits cannot be attributed exactly to individual statements.

A gated in-flight maintenance pass is interrupted after updating content but
before audit while admission/cancellation/publication make progress. A row-lock
probe confirms rollback, then a new adapter starts with fresh cursors while
foreground work resumes. Final convergence preserves protected state and delivery
intent with once-only audit. This tests dropped-future/task restart, not OS-process
termination, coordinator failover or database failover.

All four extended harness checks passed, as did the nine existing retention safety
tests, workspace all-target Clippy/compilation, formatting and changed Markdown
links. Two alternating low-entropy trials (64 new/128 history) and two high-entropy
trials (256 new/1,024 history) passed every invariant. A paced mixed-entropy run
(128 new/1,024 history) observed each mode for 65 seconds after cleanup. Autovacuum
counters rose from 0 to 4 in both modes; estimated dead tuples fell from 1,640 to
6 without maintenance and from 3,904 to 50 with maintenance. The enabled run retained
16,400 protected content bytes; allocated relation size remained 8,617,984 bytes.
These estimates and allocations establish neither complete-vacuum/erase guarantees
nor production SLOs. Raw synthetic captures retain trial and observation boundaries.
Only development dependencies were added for numeric event collection; production
crate dependencies, runtime ports, policies, schema and HTTP behavior are unchanged.
Representative sustained deployment churn, exact per-query wait attribution,
production vacuum capacity, failover/restore drills and approved SLOs remain open.

## Milestone 5 — operations and administration

The [opt-in runtime tracing package](0088-runtime-tracing.md) now adds eight
fixed-name async operation spans behind a default-disabled Cargo feature.
Only configured pool lane count is recorded; application arguments, identities,
tokens, payloads and error bodies are skipped. Applications own subscriber and
exporter installation; no global subscriber, backend or telemetry connection is
created. Default-mode runtime tests passed 15 checks (39 database/fixture tests
remain explicitly ignored in that command). The feature capture passed, and 28
feature-enabled worker/pool/outbox/recovery/retention checks passed, including 21
PostgreSQL scenarios with no ignored tests in those selected binaries. Feature
all-target compilation/Clippy, formatting, doctest checks, changed Markdown links,
core dependency inspection and implementation hooks passed. CI now adds explicit
feature compilation/capture/Clippy gates; hosted execution remains separate.
Histograms, exporter wiring, dashboards and representative overhead validation
remain open, so the broader observability and implementation checklist is partial.

The [audited pause and weight adapters](0060-audited-pause-and-weight-controls.md)
now provide application-authorized partition pause/resume and existing-queue
weight changes. Pause preserves leases and lets started attempts finish; draining
mode is refused by this command. Weight changes preserve bounded earned deficit
and funded visits and apply the new quantum on the next unfunded eligible visit.
Both changes commit before/after audit atomically. Their HTTP routes are now
implemented by 0071; remaining policy mutations, observability, and runbooks
remain open.

The [job and delivery inspection adapters](0061-job-and-delivery-inspection.md)
now add read-only job lifecycle/lease snapshots and bounded per-job delivery
history. Pages use transition-version continuation and database-time claim and
publication observations. Payload bodies and mutation tokens are omitted. Scoped
job/delivery HTTP reads are now provided by 0072; publication controls remain open.

The [bounded backlog diagnostics](0062-bounded-outbox-backlog-diagnostics.md)
now add global unpublished pages and an oldest-prefix health sample. Health
reports sampled ready/claimed/exhausted counts and explicit completeness;
incomplete samples do not establish global totals or publisher idleness.
Both reads use the existing backlog index without mutating publication state.

The [queue dispatch snapshot](0064-queue-dispatch-diagnostics.md) now combines
stored queue/head, partition limits, and resolved user-rate state in one
read-only point query. It reports combined blockers and credit metadata without
authorizing a claim or charging slots. The partition router exposes this snapshot
under 0071; global eligibility counts remain open.

The [provider start-rate update adapter](0065-audited-provider-rate-updates.md)
now applies audited, versioned interval changes without pulling committed slots
forward or forgetting the last-start bound. Attempt start persists that anchor,
and a compatibility trigger handles older writers. Policy inspection is read-only;
scoped-user rate mutation remains open.

The [partition operational controls](0067-partition-operational-controls.md)
now provide audited drain/resume and versioned provider concurrency updates.
Drain rejects new admission while existing FIFO jobs, retries, claims, and
attempts continue under normal fences and rate checks. Stopping drain cannot
resume a paused partition; the existing pause port still refuses draining.
Empty partitions stay draining until explicitly resumed. Legacy dispatch
writers remain safe but block drain progress until upgraded.
Concurrency decreases retain existing reservations above the new ceiling and
block new claims until usage falls below it. The unstarted cap is unchanged
and bounds the minimum accepted maximum. Read-only concurrency inspection
reports limits, counts, and policy version. Integration coverage includes
concurrent no-ops, locked-policy revalidation, audit rollback, overflow,
read-only inspection, FIFO retry progression, and migration upgrade/replay.
User-rate mutations, additional management HTTP routes, observability,
dashboards, reporting projections, and runbooks remain open.

The [unstarted capacity control](0068-unstarted-capacity-control.md) now exposes
an audited, versioned cap setter and read-only policy inspection. It refuses
values above current concurrency or below current unstarted reservations.
Existing handoffs retain their tokens and deadlines. Compatible claim writers
use the smaller of caller and stored caps, so a durable decrease applies without
refreshing the caller; smaller local caps stay conservative after increases.
This enables a cap decrease followed by a concurrency decrease through supported
adapters. Legacy claim writers still fail closed on mismatched caps until
reconfigured/upgraded. User-rate policy mutation, timing changes, additional
management HTTP routes, and broader observability remain open.

The [partition operational diagnostics](0069-partition-operational-diagnostics.md)
now provide database-time point health with stored mode, counters, rate slots,
policy versions, coordinator observations, and combined partition blockers.
Separate 1–100 active-queue pages include held, leased-head, and retry-wait
queues, with exclusive ring-position continuation and one lookahead. The
held-inclusive inspection index preserves scheduling's separate active-ring
predicate. Read-only/nonlocking tests cover snapshots, missing/empty scopes,
changing membership, invalid metadata, and corrupt lookahead/returned heads.
Sparse/dense PostgreSQL 17 plans confirm capped candidates and exact head
lookups. These observations do not authorize claims, reconcile counters,
certify a completed drain, or provide aggregate eligibility/oldest eligible age.
The partition router exposes these reads under 0071; metrics export and broader
operational tooling remain open.

The [audited retry-wake adapter](0070-audited-retry-wake.md) now makes one future,
unleased retry head due using an inspected lifecycle transition version. It
preserves lifecycle state/version, FIFO, attempts, credit, counters, leases,
and rate slots and retains paused/held gates. Stale versions, other states,
non-head work, cancellation, and elapsed deadlines refuse mutation; already-due
retries are no-ops. Readiness and actor/reason before/after audit commit together,
with deadline-safe rollback. Real lifecycle tests prove FIFO resumption, fresh
lease tokens, stale-request rejection after claim and a later retry cycle, and
unchanged terminal outbox/counter behavior. Terminal replay, bulk retry, user-rate
mutation, other job HTTP commands, and metrics export remain open.

The [initial partition management API](0071-partition-management-http-api.md)
now exposes three inspection routes and seven audited desired-state controls in
an optional Axum crate. Application policy authorizes the exact partition/user
and operation and supplies the authenticated audit actor. It runs before body
parsing or repository access; unknown body fields cannot override actor/scope.
Bounded inputs/pages, sanitized JSON errors, wide decimal strings, UTC timestamps,
and non-cacheable responses are covered by HTTP tests. PostgreSQL tests verify
all setters, no-op audit behavior, policy conflicts, missing resources, forbidden
operations, and unchanged rejected mutations. A real loopback HTTP/PostgreSQL
collection passed 14 requests and 57 assertions, including OpenAPI response
schemas. Workspace verification passed all 252 tests, including PostgreSQL and
runtime integration, plus format, check, Clippy, and doctest commands. The initial
partition transport package is complete; M5 remains partial.

The [scoped job inspection extension](0072-scoped-job-management-inspection.md)
now adds optional lifecycle/lease and delivery-history HTTP reads with exact
partition/user/job/operation authorization before storage. PostgreSQL applies
all identity predicates in each statement; delivery scope and page share one
snapshot. Missing/wrong-scope jobs return 404, known empty history returns 200,
and one lookahead closes exact final pages. Core public contracts, PostgreSQL
read-only/nonlocking and corruption checks, HTTP scope/wire tests, and PostgreSQL
query plans cover this extension. The live collection now passes 25 requests and
106 assertions, including response schemas and chained delivery continuation.
Workspace verification passed all 263 tests with no skips, plus compilation,
Clippy, formatting, and doctest commands. The management production graph remains
independent of PostgreSQL and worker runtime. Other job mutations, global outbox
HTTP, user-rate control, and observability remain open.

The [scoped retry-wake HTTP extension](0073-scoped-retry-wake-http.md) now adds
an opt-in, explicitly authorized readiness override carrying the inspected
lifecycle version. Scope predicates apply during routing discovery and again
under normal writer locks, so ownership changes/disappearance cannot mutate or
expose a foreign version. The existing audited transaction preserves FIFO,
credit, attempts, lifecycle version, leases, counters, rate slots, held/paused
gates, and outbox. Matching already-due retries are no-ops; stale and policy
refusals are explicit. Core public API, PostgreSQL races/rollback, and HTTP
inspect/wake/repeat/refusal tests cover the package. The live collection now
passes 35 requests and 151 assertions. Full workspace verification passed all
276 tests with no failures or ignored tests using the documented `cargo test`
fallback, plus compilation, Clippy, formatting, and doctests. The management
production graph remains independent of PostgreSQL and runtime. M5 remains partial.

The [code-generated management OpenAPI migration](0074-code-generated-management-openapi.md)
now derives OpenAPI 3.1 from typed transport DTOs, request parameters, and the same
Utoipa/Axum registrations used by all five public router constructors. Thirteen
operations retain their permissions, authorization-before-body order, and runtime
semantics. Full and capability-specific documents are available to applications;
`OPENAPI` remains the committed generated snapshot. CI checks that both this
snapshot and its local collection are current. Contract tests cover router/profile
parity, required nulls, wire constraints, authentication/header metadata, and
snapshot determinism. The corrected nullable queue-head schema matches existing
empty-queue responses. The live collection passes 36 requests and 156 assertions.
Utoipa remains confined to management; PostgreSQL and worker runtime remain absent
from its production dependencies. Full workspace verification passed all 280 tests
with zero failures or ignored tests using the documented `cargo test` fallback,
plus compilation, Clippy, formatting, and doctests. Other M5 capabilities remain
open.

The [scoped cancellation and expiry HTTP extension](0075-scoped-cancellation-and-expiry-http.md)
now adds an explicit lifecycle constructor with independent `CancelJob` and
`ExpireJob` permissions. Application-owned events and limits stay outside request
bodies. PostgreSQL enforces all partition/user/job predicates at discovery and
again under global-capacity/partition/queue/job writer locks. Cancellation
terminalizes unleased or unstarted jobs, or durably requests started cancellation
without releasing reservations. Expiry refuses leased and not-due work. Repeats
retain terminal delivery identity without extra events or audit. Both commands
act on the current job without a lifecycle-version precondition; prior
constructors retain their capabilities. Generated OpenAPI now covers 15 operations
and six profiles. Public core, direct PostgreSQL scope/legacy-race, HTTP
scope/lock-wait/rollback/lease/refusal, and profile parity tests cover the package.
The live collection passes 50 requests and 218 assertions. Full workspace
verification passed all 292 tests with zero failures or ignored tests, plus
compilation, Clippy, formatting, doctests, and generated-artifact checks. M5
remains partial.

The [global outbox HTTP diagnostics extension](0076-global-outbox-http-diagnostics.md)
now exposes bounded unpublished-delivery pages and oldest-prefix health through
a standalone opt-in router. A separate global authorizer grants page and health
operations independently; partition/job access does not confer cross-partition
visibility. Authorization precedes query parsing and storage. Paired timestamp/ID
cursors retain microseconds and allow pre-epoch keys; full-page continuation is
explicitly a hint that can lead to an empty page. Health reports bounded sample
limits, completeness, and ready/claimed/exhausted classes without global-total or
publisher-idleness claims. Existing PostgreSQL reads need no schema or behavior
changes. The full generated document covers 17 operations and seven profiles.
In-process and PostgreSQL HTTP checks cover authorization, precision, tied-time
and cross-partition pages, read-only connections, unchanged durable state,
composition, and sanitized failures. The live collection passes 68 requests and
297 assertions. Full workspace verification passed all 302 tests with zero
failures or ignored tests, plus compilation, Clippy, formatting, doctests, and
generated-artifact checks. M5 remains partial.

The [scoped reconciliation and repair HTTP extension](0077-scoped-reconciliation-and-repair-http.md)
now adds read-only and explicitly repair-enabled queue/partition constructors.
Four independent exact-scope permissions precede parsing and repository access.
Bounded reports preserve limit-plus-one observations and null exact counter-match
flags when incomplete. Repairs accept only authenticated reason/budget commands,
recount after normal writer locks, and audit actual previous/corrected values
atomically. Matching repeats add no audit; incomplete or over-policy recounts
are refused. Queue head/count repair preserves credit when the head is unchanged;
partition repair leaves queue/global state, policies, jobs, leases, rates, and
outbox intact. Existing core/PostgreSQL contracts and algorithms are reused.
The generated full API now contains 21 operations and nine constructor profiles.
HTTP and PostgreSQL tests cover detect/repair/recheck/repeat, concurrent no-ops,
audit rollback, scope and budget refusals, read-only checks, and recounts after
writer-lock waits. The live collection passes 97 requests and 427 assertions.
Full workspace verification passed all 314 tests with no failures or ignored
tests using the documented `cargo test` fallback, plus compilation, Clippy,
formatting, doctests, and generated-artifact checks. Hosted CI/act verification
is separate from this local evidence. M5 remains partial; other job controls,
broader observability, and tooling remain open. Global capacity HTTP is implemented separately below.

The [global capacity HTTP extension](0078-global-capacity-reconciliation-http.md)
now adds separate read-only and explicitly repair-enabled constructors. Independent
global check/repair permissions through `CapacityAuthorizer` precede parsing and
storage; partition/job and outbox grants confer neither. Bounded reports retain
lookahead/null exact-match semantics and lossless stored counters. Repairs accept
only reason/budget, recount under the singleton writer lock, and audit authenticated
actors and actual corrections atomically. Repeats add no audit; incomplete and
over-policy counts are refused. Queue/partition state, jobs, policy limits,
leases, credit, rates, and outbox remain unchanged. Existing PostgreSQL adapters
are reused without migrations. HTTP and PostgreSQL checks cover cross-partition
detect/refuse/repair/recheck/repeat, independent permissions, closed inputs,
concurrent no-ops, audit rollback, policy refusal, read-only connections, and
recount after waiting on a writer. The full generated API contains 23 operations
and eleven constructor profiles; the real Axum/PostgreSQL collection passes
110 requests and 484 assertions. Local syntax/schema lint reports no issues.
Full workspace verification passed all 323 tests with no failures or ignored
tests using the documented `cargo test` fallback, plus compilation, Clippy,
formatting, doctests, generated-artifact checks, and changed Markdown link checks.
Both implementation commit hooks passed. Hosted CI/act verification is separate
from this local evidence. M5 remains partial; other job/policy controls, broader observability, and tooling
remain open.

The [bounded eligibility and recovery package](0079-bounded-partition-eligibility-diagnostics.md)
extends the same open operations branch with core/PostgreSQL aggregate diagnostics,
an opt-in exact-partition HTTP read, and [operator runbooks](operations/README.md).
One statement selects a bounded active ring prefix before indexed head/shared-rate
probes and reuses point-queue validation/blockers. Lookahead detects completeness
but is not decoded or classified. Simultaneous blocker counts overlap; incomplete
counts and oldest sampled readiness are not partition totals or minima. Readiness
age measures elapsed time since persisted ready_at, not continuous eligibility.
The existing router constructors retain their capabilities and dependencies.
Core/public, HTTP, and PostgreSQL checks cover bounds, scope/permission isolation,
complete/partial/empty/missing samples, all rate scopes, due retries, leases,
held/paused/draining gates, corrupt sampled/lookahead metadata, read-only access,
and unchanged state. Sparse/dense PostgreSQL 17 captures with long terminal history
show bounded active-index candidates, indexed FIFO heads, and lateral rate probes;
fixture timing does not establish production performance. The full generated API
now contains 24 operations and twelve profiles; the real Axum/PostgreSQL collection
passes 116 requests and 511 assertions, and local collection lint has no issues.
Runbooks cover diagnosis, saturation/provider outage, worker/coordinator recovery,
bounded repair, delivery backlog, application-owned backup/restore, and shutdown.
Full workspace verification passed all 332 tests with no failures or ignored
tests using the documented `cargo test` fallback, plus compilation, Clippy,
formatting, doctests, generated-artifact checks, and changed Markdown link checks.
Implementation/live-workflow commit hooks passed. Hosted CI/act verification and
application-specific operational drills remain separate from this local evidence.
M5 remains partial: other job/policy controls, metrics, projections, dashboards,
and deployment-specific operational validation remain open.

The [operational metrics and recovery-drill package](0080-operational-metrics-and-recovery-drills.md)
continues on the same branch with an opt-in global Prometheus text endpoint,
fixed bounded deployment aliases, independent MetricsAuthorizer access, stored
capacity/lease gauges, and bounded eligibility/outbox samples with completeness
and independent observation timestamps. Missing age series are omitted; failed
scrapes emit no partial success. Core recovery observations and additive runtime
observed entry points feed local saturating counters of returned batch results.
They preserve prior construction/default behavior, grant no scheduling authority,
and cannot establish exact durable totals or liveness after unreturned commits.
Management retains its production dependency boundary; the runtime edge is
limited to dev-dependencies for application-composition drills. The full generated
API has 25 operations and thirteen constructor profiles, including text success
and sanitized JSON errors. The real Axum/PostgreSQL collection passes 121 requests
and 533 assertions; local collection lint has no issues. Six PostgreSQL drills
verify takeover fencing, once-only stalled handoff recovery, uncertain handler-budget
exhaustion and safe retry, partial-cycle observations, timeout/shutdown, publisher
retry with stable delivery ID, and read-only unchanged durable state. The
[metrics/drill runbook](operations/metrics-and-drills.md) documents wiring,
cardinality, sample/counter interpretation, and reproducible fixture commands.
Full workspace verification passed all 345 tests with no failures or ignored
tests using the documented cargo test fallback, plus compilation, Clippy,
formatting, doctests, generated-artifact checks, changed Markdown link checks,
and production dependency inspection. Implementation/live-workflow commit hooks
passed. Hosted CI/act and deployment-specific chaos/restore drills remain
separate from local fixture evidence. M5 remains partial: OpenTelemetry,
histograms, dashboards, projections, remaining controls, and deployment
operational validation remain open.

The [timeout ownership clarification](0081-application-timeouts-and-handler-budget.md)
now names the generic outer budget `ExecutionTiming::handler_timeout` and its
validation variant `HandlerTimeoutNotBelowLease`. Applications configure and
interpret their own provider-client timeouts and report generic outcomes; the
scheduler does not classify transport errors. Argument order, persisted generic
start budgets, conservative handoff/margin/lease arithmetic, and outer-exhaustion
recovery behavior remain unchanged. This is an explicit pre-release Rust source
migration without an alias, schema migration, HTTP change, or new dependency.
Two real PostgreSQL worker tests demonstrate application-caught timeouts choosing
retryable or terminal outcomes before the handler budget expires, with normal
fenced reservation release and FIFO preservation/advance. The stalled-handler
drill and runbooks now use handler-budget terminology. All 97 core tests and
28 affected PostgreSQL/runtime/drill tests passed with no failures or ignored
tests, plus workspace compilation, Clippy, formatting, doctests, generated-artifact
checks, and changed Markdown link checks. HTTP contracts/live artifacts are
unchanged, so no new live-workflow commit or repeat collection run was needed.
Hosted CI remains separate from this local verification.

- Provide the authenticated job/policy controls enumerated in 0110, with explicit
  permissions, audit, generated contracts and live workflow verification.
- Validate bounded eligibility/readiness observations against deployment workloads;
  global unbounded totals and continuous eligibility duration are not implemented.
- Expose each user queue's head, FIFO depth, weight, deficit, eligibility
  reason, quota use, and diagnostic position.
- Add audited pause, drain, rate/weight change, cancellation, retry, and scoped
  reconciliation commands.
- Extend bounded telemetry with OpenTelemetry integration and useful histograms;
  keep user/job identities out of labels.
- Send detailed audit/history to a reporting store or read replica.
- Add recoverable Redis cache projections for configuration, candidate hints,
  and management reads, followed by PostgreSQL claim revalidation.
- Exercise the generic operations runbooks in application-specific failover,
  provider outage, restore, and graceful-termination drills.

Exit criteria: operators can diagnose and remediate a queue through supported
APIs and dashboards, without raw job deletion or Redis-key maintenance.

## Milestone 6 — application-owned deployment and resilience

Under [0109](0109-library-delivery-scope.md), deployment assets, standalone hosts,
PgBouncer/orchestrator configuration and deployment rehearsals are consuming
application responsibilities. The following rollout guidance is not a library
implementation checklist. Retain the library's finite correctness/shutdown tests.

- Deploy admission/API, coordinator, and worker roles separately; they may
  share an image but have independent scaling policies.
- Generate a unique instance ID per pod; stop new claims before termination.
- Set termination grace periods above handler timeout plus completion margin.
- Use bounded PostgreSQL pools and PgBouncer for scheduler components.
- Test HPA scaling, rolling updates, eviction, network partitions, database
  failover, and outbox-backlog recovery without a publisher.
- Ensure scheduler PostgreSQL has isolated resource budgets from application
  write models and read-model projections.

The [concurrent resilience package](0086-concurrent-resilience-drills.md) now
implements three bounded disposable PostgreSQL/runtime drills alongside real
admission and ClaimWorker activity. Lost started workers retain their lease until
natural database-time expiry, race once-only retry recovery, reject the old token
and resume FIFO safely. Coordinator takeover rejects old preparation/claim
fences while current-token workers finish. A named waiting admission backend is
terminated before commit, then identical admission reconnects and repeats without
quota/sequence growth. Forty-three jobs complete with forty-four authorized
attempts, forty-three terminal outbox intents and exactly one started retry audit.
The three drills and ten existing durable-dispatch checks passed on PostgreSQL
17.11, plus workspace all-target Clippy, formatting, changed Markdown links and
implementation hooks. [Fixture notes and capture](../crates/wdrr-scheduler-runtime/benchmarks/concurrent_resilience.md)
state the fault boundaries. These are finite library fixtures, not deployment
chaos, database failover, ambiguous-commit or provider cancellation proofs.
Application idempotency and deployment-specific acceptance remain required;
Milestone 6 exit criteria remain open.

The completion-reconnect extension now adds a fourth concurrent resilience drill.
A dedicated worker success-completion connection is terminated while a control
lock prevents commit. The worker reports Success(Unavailable), preserving the
started lease/token, FIFO head and one attempt with no terminal outbox intent.
Original-attempt completion succeeds after reconnect; two replays through fresh
connections return the same delivery/version without another handler call or
additional terminal transition. Main was integrated after the 0085 validation
branch merged. All four resilience drills and twelve merged durable-dispatch
checks passed on PostgreSQL 17.11, with 57 completed resilience jobs, 58 authorized
attempts, 57 terminal outbox intents and one started retry audit. Workspace
all-target Clippy, formatting, changed Markdown links and implementation hooks
also passed. Known pre-commit interruption and post-commit replay through fresh
connections do not simulate an actual lost commit acknowledgement or database
failover; those deployment acceptance cases remain open.

The committed-response-loss extension now adds a fifth resilience drill. A
test-only success-completion adapter commits through PostgreSQL, sends its
receipt only to the fault controller, and returns Unavailable to the worker.
Durable success, cleared lease, exact counters and one outbox intent must coexist
with that worker error. Two matching replays through fresh connections return
the stored delivery/version, without handler replay or recovery work/audit.
All five resilience drills and twelve durable-dispatch checks passed on
PostgreSQL 17.11; resilience totals were 71 completed jobs, 72 authorized attempts,
71 terminal outbox intents and one started retry audit. Workspace all-target
Clippy, formatting, doctest checks, changed Markdown links and implementation
hooks also passed. ClaimWorker and completion-port Rustdoc now clarify existing
commit uncertainty rather than implying every storage error preserves a lease.
Runtime behavior/signatures are unchanged. The response suppression models the
repository-port boundary, not an actual PostgreSQL acknowledgement loss, network
partition or database failover; deployment-specific acceptance remains open.

Exit criteria: chaos tests show safe failover with no duplicate or lost logical
job across replica churn, and SLOs hold at expected peak load.

## Milestone 7 — load validation and first provider cutover

- Benchmark admission, claims, completion, maintenance, and administrative
  reads separately.
- Test noisy/quiet users, mixed weights and costs, cross-provider user-rate
  contention, long calls, full quotas, and simultaneous queue readiness.
- Test representative and stress-level user populations with sparse and dense
  active queues, cache loss, and
  supported lifecycle races. Quarantine scenarios apply only if implemented.
- Validate bounded retention/cleanup under load and concurrent lifecycle,
  admission, and publication without losing required history or deduplication.
- Measure PostgreSQL lock waits, transaction latency, I/O, autovacuum, index
  growth, and connection-pool saturation.
- Canary one provider using isolated table, worker, metric, and outbox-event
  namespaces.
- Compare observed shares and queue age to the reference WDRR model.
- Rehearse rollback by stopping admission and reconciling durable job/domain
  state through idempotent APIs.

Exit criteria: controlled-provider acceptance criteria and SLOs pass, rollback
is rehearsed, and production enablement is approved.

The initial [scope decision in 0082](0082-optional-quarantine-and-retention.md)
deferred both quarantine and retention. Its retention deferral is superseded by
[0083](0083-required-retention-optional-quarantine.md): retention and safe cleanup
are required remaining work; job quarantine/successor release remains optional.
The baseline, active design, roadmap, and agent guides reflect this distinction.
This correction changes planning only, adds no cleanup/deletion behavior, and
leaves all current runtime/schema behavior intact. Changed Markdown links and
diffs passed verification; unrelated Rust tests were not rerun.

## Optional quarantine enhancements

Under [0083](0083-required-retention-optional-quarantine.md), individual-job
quarantine/sideline and idempotent successor-at-tail release are unimplemented
optional enhancements to consider only when needed. Their absence does not block
current milestone acceptance, release, production readiness, or load validation.

Retention/cleanup is separate required maintenance in Milestone 4 and does not
depend on quarantine. Decision 0084 now implements bounded payload scrubbing
with retained metadata and audit; representative load validation remains open.
Existing queue hold/release, cancellation, expiry, audit,
outbox, idempotency, and lease-safety guarantees remain required.

## Milestone 8 — optional partitioned high-throughput mode

Start only when measurements prove strict-mode coordination is the bottleneck.

- Define stable queue-to-shard assignment and resharding strategy.
- Add a capacity allocator with explicit permit batch, expiration, and
  reclamation behavior.
- Specify and expose cross-shard fairness skew and allowed burst bounds.
- Preserve strict mode as default; make policy changes safe per partition.
- Benchmark partitioned mode against strict mode and document the trade-off.

Exit criteria: users explicitly opt into bounded partitioned fairness; it is
never represented as exact global WDRR.

## Delivery order

Milestones 0–3 establish the correct scheduler. Milestones 4–6 make it
operable in replicated production. Milestone 7 is the production gate.
Milestone 8 is an optimization, not a prerequisite.


The [shared user-rate package](0102-shared-user-rate-controls.md) now implements
exact-key public ports, replay-safe last-start anchor and audit-scope migrations,
and existing-row audited setters/inspection with opt-in known-abort retry. Claims,
starts and shared diagnostics preserve initial version-one mismatch refusal and
accept explicitly updated versions. Old claims refuse start without mutation,
decline and redispatch; two partition starts serialize on one shared slot. All
three scopes accept an explicit update after an initial mismatch. Operations
explain reader upgrades, exact shared authority, conservative slots and uncertain
outcomes. The independent HTTP/live workflow and remaining policy/start backoff
races stay open; this is partial package progress, not milestone completion.

Verification passed 32 selected PostgreSQL scenarios: four schema/anchor/audit,
four setter/retry, seven attempt-start, one claim, four dispatch diagnostics,
ten dispatch retry and two ring cases. Workspace all-target/all-feature Clippy,
two doctests, formatting and commit hooks passed. Injected aborts do not prove
engine deadlock cycles or unknown wire commits. Dedicated load binaries were not
executed under 0094; hosted CI and final exact-commit acceptance remain separate.


The 0102 backoff coverage now includes competing same/different setters, current
version exhaustion, and a real fenced start committed while a setter waits after
a confirmed abort. Retry re-reads actual policy/anchor/slot, audits the correct
before values, preserves the committed job/provider/queue state, or returns a
no-op/refusal without adding audit. The selected setter/start binaries passed
thirteen PostgreSQL scenarios; PostgreSQL all-target Clippy and commit hooks
passed. The exact HTTP paths, two constructor/profile boundaries, independent
shared-target authorizer and wire/error contract are now recorded before handler
implementation. HTTP handlers, generated artifacts and live workflows remain
pending. Load execution remains deferred under 0094; no hosted CI, engine deadlock
or uncertain wire-commit acceptance is inferred from these fixtures.


The [0102 shared user-rate package](0102-shared-user-rate-controls.md) is now
implemented through independent HTTP inspection/management constructors. Six
GET/PUT operations cover exact namespace/tenant/provider user keys; separate
inspect/set grants precede mutation body parsing and storage. Authenticated actors
feed the audited setter. Existing constructors retain their capabilities. Typed
DTOs and shared registrations generate 31 total operations across fifteen router
profiles. The operations guide includes exact paths, separate credentials,
closed decimal-interval bodies, missing/no-op/bounds semantics and reader-upgrade
order. All 0102 acceptance checklist items now have implementation evidence.

Five ordinary shared-rate HTTP tests, the four constructor/OpenAPI contract tests,
and one real PostgreSQL HTTP scenario passed. The management crate's ordinary
library/integration regression suite passed with its database scenarios explicitly
ignored; the new PostgreSQL scenario was separately executed. Workspace all-target/
all-feature Clippy, two workspace doctests, formatting, generated OpenAPI/collection
drift checks and syntax/collection lint passed. The saved loopback/PostgreSQL run
passed 164 requests and 718 assertions with cloud reporting disabled. Shutdown
verified exactly three authenticated exact-key policy audits; no-op repeats and
rejected requests added none. The fixture preserves initial default consistency
before applying an explicit later version. This is functional evidence, not load
acceptance. Other main inventory requirements, hosted CI, final exact-commit
verification and external deployment gates remain open; dedicated load execution
stays deferred under 0094.


The [0103 bounded wake-advice package](0103-bounded-dispatch-wake-hints.md) now
adds the public object-safe read port and PostgreSQL inspection implementation.
The adapter reuses the indexed bounded eligibility statement and shared blocker
decoder, reports explicit sample completeness, excludes lookahead from decoding,
and returns a time only for a complete prefix's pending/retry heads with purely
timed blockers. It combines readiness/provider/user slots, excludes opportunities
at or after the deadline and changes no durable scheduling state. Empty/missing
and non-timed blocked cases retain distinct observations. Runtime runner/pool
wait integration remains pending; existing dispatch still uses configured polls.

The new external-consumer core check and four new PostgreSQL cases passed, along
with four existing queue dispatch PostgreSQL regressions. Read-only connections
observed without waiting for held writer row locks; full stored snapshots stayed
unchanged. All user scopes, explicit versus initial policy, future retry/pending
heads, deadline equality, corrupt lookahead/prefix, mode/capacity/hold/cancellation/
expiry/lease gates and missing/empty cases were exercised. Workspace all-target/
all-feature Clippy, two doctests, formatting and commit hooks passed. No schema or
HTTP contract changed. This is partial 0103 implementation evidence; final main
acceptance and user-deferred load execution remain open.


The [0103 wake-hint package](0103-bounded-dispatch-wake-hints.md) now implements
explicit runner/pool integration with validated read budget, sample limit and
minimum delay. Relative database times map to monotonic local waits; read time,
timeouts and floors never extend the original polling deadline. Missing,
incomplete, malformed or failed hints retain that deadline. Successful idle/rate
outcomes and the already configured consecutive-continuation pause may shorten
waits; earlier continuation scans remain prompt. A real future retry fixture
motivated this yield refinement without interpreting a scan bound as idle.
Pool validation covers every lane before work begins. Hint reads occur outside
local dispatch locks and writer transactions; the unchanged supervisor stops and
drains siblings after shutdown/error. Existing entry points retain polling.

Default-mode timing/public-runner checks and six PostgreSQL runner/pool scenarios
passed during runner integration. Final tracing-enabled verification passed eight
PostgreSQL scenarios and eighteen ordinary checks: eleven runtime unit cases,
five public-port wake tests, one tracing capture and one settings test. Real
fixtures cover future retry FIFO, worker waves/capacity, sibling completion-error
drain, shutdown-after-claim and independent partition progress. Paused-clock
fixtures cover exact configured wait choices, floor/read time, deadline caps,
malformed/error/timeout fallback, stop changes and stalled-read lock independence.
Workspace all-target/all-feature Clippy, three doctests (including public wake
wiring), formatting, documentation links and hooks passed. No schema or HTTP
artifact changed. M3.05 implementation is present; final whole-project exact-
commit checks, Redis projections/rebuild, other inventory requirements and
external acceptance remain open. Dedicated load execution stays deferred under
0094; clock-controlled fixtures are functional tests, not deployment latency SLOs.


The [0104 recoverable cache package](0104-recoverable-cache-projections.md) now
introduces the optional fifth member `wdrr-scheduler-cache`. It currently depends
only on core; no existing crate depends back on it. Public keys/values cover the
four versioned policy controls, partition health, exact active-queue pages and
bounded wake advice. Repository composition dispatches exact scopes/cursors/budgets
to existing read ports, preserves absence/errors and refuses malformed results.
Provisional candidate views retain page observation/continuation, include only
locally ready unheld pending/retry heads, and remain distinct from `PreparedHead`.
They cannot skip strict PostgreSQL traversal or supply scheduling authority.

Six public consumer tests passed for all source families/shared scopes, exact
bounds, missing/failure/malformed responses, wide policy versions, candidate
selection and page preservation. Workspace all-target/all-feature check and
Clippy, three doctests, formatting and hooks passed. Normal dependency trees show
cache → core only and no normal dependencies for core. CI adds an independent
cache-library compile gate; hosted execution is not claimed. L1 storage, clock/
expiry, bounded codec, Redis, loss fallback, refresh/rebuild and actual cache/PG
integration remain pending. This is a source foundation, not a working Redis or
L1 cache. M0.08/M5.07 and broader main acceptance stay partial. Dedicated load
execution remains deferred under 0094.


The 0104 cache package now implements canonical hashed deployment/family/scope/
page/budget identities and a version-one byte-bounded typed codec for all seven
projection families. Closed envelopes and remote field definitions isolate Serde
from core, preserve nullable metadata, wide decimal integers and signed nanosecond
timestamps, and reject wrong identities, unknown/duplicate fields, unsupported
versions and invalid projections. A bounded writer refuses oversized serialization;
decode checks the byte ceiling before parsing. Health/queue metadata guards reject
invalid capacity/coordinator shape, non-normalized intervals and duplicate queued
identity without treating observations as authority. No cache backend is installed.

Eighteen cache consumer checks passed: eight codec cases, four identity cases and
six source/projection cases. They include independently computed digest vectors,
all families/shared scopes, exact byte boundaries, malformed/untrusted data,
wide values, pre-epoch/sub-microsecond timestamps and candidate-page preservation.
Workspace all-target/all-feature check and Clippy, four doctests (including the
public codec example), formatting, local documentation links and hooks passed.
Dependency inspection confirms core remains dependency-free and serialization/
hashing stay in the optional cache member. No PostgreSQL, Redis or load scenario
was executed for this codec-only change; durable SQL/writer and runtime code
are unchanged.
L1 storage, clocks/expiry, version-floor lookup, Redis, fallback and bounded
refresh/rebuild remain open, as do broader main implementation and external gates.
Dedicated load execution remains deferred under 0094.


The [0105 elapsed-clock boundary](0105-monotonic-clock-boundary.md) now resolves
M1.08's clock interface through the real advisory L1 consumer. The dependency-free
core port and cache settings/read contracts are in `1318b02`; bounded L1 storage,
source fallback and refresh are in `bca4519`; operating guidance is in `782f8b1`.
Local residency never replaces PostgreSQL scheduling time. The optional cache
member now uses Tokio timers for cooperative source budgets without adding a
core dependency or reverse cache edges. Fourteen L1 behavior checks, three
settings/request checks, the external core clock test and two compiled cache
examples passed; all cache consumer checks total 35. Workspace all-target/
all-feature check and Clippy passed, and core's normal dependency tree is empty.

At the L1 checkpoint, M0.08/M5.07 remained partial with Redis, advisory cached
wake composition and PostgreSQL-backed cache recovery pending under 0104. Other main-inventory items and deployment acceptance remain
open; dedicated load execution remains deferred by the user under 0094.


The 0104 Redis layer now has a bounded contract (`f1b5b82`), opt-in exact-key store
(`8ebad26`), L1/L2 source fallback and expiry-preserving promotion (`6a9ca8e`), and
operating/CI guidance (`21b0136`). Default cache builds exclude Redis; core retains
no normal dependencies and other production crates acquire no cache dependency.
The fixed Redis script bounds body size/positive expiry before transfer. Atomic
PX writes, bounded connection operations and source error semantics preserve the
non-authoritative boundary. Bounded exact-key refresh rebuilds either layer and
retains earlier cache-only progress after a later source failure.

The exact new CI nextest command passed locally: 44 tests across eight binaries,
none skipped, with two threads and seven disposable Redis 7.4 fixtures. All nine
Redis-specific checks and three compiled examples passed. Workspace all-target/
all-feature check and Clippy, default cache compile, format, dependency boundaries
and workflow YAML parsing passed. Hosted workflow execution is not claimed.
Real expiry/corruption/loss/outage/reconnect, both promotion TTL bounds, known
policy versions, missing/error preservation and bounded synthetic-source rebuild
are now verified. These are functional tests; no dedicated load execution ran.

M0.08/M5.07 still require PostgreSQL-backed cache recovery and the explicit cached
advisory wake integration under 0104. Reporting/history, observability exports,
hosting/deployment examples, remaining main-inventory checks and external acceptance
remain open. Dedicated representative load execution stays deferred under 0094.


The [0104 cache package](0104-recoverable-cache-projections.md) now completes its
explicit advisory wrapper (`4655560`), real PostgreSQL/Redis source and gated
execution checks (`a5fc25c`), continuous runner/pool composition (`c597fd0`) and
operations (`1c326c4`). Stale advice cannot bypass current holds, FIFO, coordinator
fences or attempt-start gates. All seven source families refill both layers
without durable mutation; known version floors bypass old policy values and
source errors remain errors. Far-future L1/Redis advice and Redis loss retain
normal polling/shutdown without leasing future work. No authoritative or existing
HTTP port silently acquires cache behavior; integration dependencies remain dev-only.

The exact cache CI command passed locally: 50 checks across ten binaries, none
skipped, two threads and ten Docker-backed Redis or compound PostgreSQL/Redis
fixtures. Workspace all-target/all-feature check and Clippy, seven workspace
doctests, independent default cache compile, dependency/feature audits, formatting,
workflow parsing and changed documentation links passed. M0.08/M5.07 implementation
is present; the inventory also records the completed 0105 clock boundary. This is
not final whole-project or hosted-CI acceptance. Reporting/history, telemetry/
exporters/dashboards, hosting/deployment examples, explicit broader control scope
and remaining functional coverage/final verification stay open. Dedicated load
execution remains deferred under 0094; no production/SLO acceptance is claimed.


The [0106 telemetry package](0106-runtime-telemetry-and-dashboards.md) now has its
contract (`64d589a`), optional runtime OpenTelemetry metrics layer (`ec25a51`),
three bounded async operation spans (`3bb2bf5`) and operating/CI guidance (`d2d909c`).
Six fixed local span-lifetime distributions use an application Meter and explicit
validated buckets; no fields, subscriber/exporter globals or durable authority are
added. Eight SDK tests cover all six actual operations, privacy, exact counts/
buckets, errors/drop/timeout and scoped subscriber isolation. SDK is dev-only;
default runtime builds exclude telemetry frameworks and core remains dependency-free.

Ordinary runtime nextest passed 28 checks without features and 37 with telemetry
(50 ignored database/load cases skipped per mode). These totals include two pure
load-profile parameter/order unit checks, not workload execution. A separate
three-case PostgreSQL selection passed worker success, handler-budget recovery
and stalled-publication shutdown with telemetry enabled. Workspace all-target/
all-feature check and Clippy, three runtime doctests, default/dependency audits,
formatting and workflow/documentation checks passed. No full ignored/load suite
or hosted CI run is claimed. M5.05 remains partial until runnable exporter examples
and collector/dashboard artifacts are implemented and validated; reporting,
hosting, control-scope reconciliation and final main acceptance remain open.


The [0106 telemetry package](0106-runtime-telemetry-and-dashboards.md) now completes
its runnable application (`c0b629c`), pinned Collector/Prometheus/Grafana reference
and validator (`8e601d0`), and operating/independent CI job (`16db712`). The example
owns stdout/OTLP metrics/traces, bounded example settings and teardown without
installing library globals. SDK/exporter/TLS/bridge dependencies remain dev-only.
The exact CI pipeline command passed locally: actual stdout count/traces,
unavailable-exporter failure, real OTLP count 3 and expected buckets/resources,
three Collector traces, two provisioned dashboards, nineteen valid expressions
and Grafana datasource access. Scoped cleanup removed the disposable project.
Management panels remain empty until an application supplies its authenticated
scrape; empty reference queries are not populated production-state evidence.

Eight SDK checks and tracing privacy capture, workspace all-target/all-feature
check and Clippy, eight workspace doctests, default/dependency audits, format,
static assets, workflow parsing and changed documentation links passed. M5.05
reference implementation is present; application resource/auth/alert choices,
workload-derived buckets, overhead and actual deployment acceptance remain open.
No hosted CI or load workload is claimed. Reporting/history, reusable hosting,
broader control-scope reconciliation, remaining functional gaps and final exact-
commit whole-project verification remain required under the original main goal.

The [0107 reporting package](0107-durable-audit-reporting.md) now supplies bounded
core ports (`7cc3b78`), atomic capture and frozen-history upgrade (`0d36f07`), and
audited create-only binding plus bounded backfill (`2b63ee9`). Five core consumer
checks, six real PostgreSQL schema/upgrade/privilege fixtures, four writer fixtures
and eight representative existing regressions pass. Known-abort injection proves
binding/backfill rollback and bounded retry; receipts and scheduling data remain
preserved. Core retains no normal dependencies. Targeted Clippy and commit hooks
pass. The earlier completion refusal did not recur; its cause remains unconfirmed
and its assertion now reports the exact outcome. M5.06 remains partial until
claim/body/ack, actual sink/runtime export, examples and operations are complete.
Main implementation remains active; user-deferred load validation is unchanged.

The 0107 source delivery adapter (`ee1de0d`) now implements closed version-one JSON
serialization with pre-transfer byte caps, generation leases and fenced receipt
acknowledgement. All seventeen reporting PostgreSQL fixtures pass together. The
generic runtime reporter (`f84e1cc`) adds one timeout-bounded backfill/claim/sink/ack
step and explicit busy/idle/retry polling with shutdown drain. Eight orchestration
tests pass under default and all features, as do tracing privacy capture and the
eight existing telemetry checks. Relevant Clippy and commit hooks pass. Durable
sink acceptance/replay, the runnable application and operating/CI validation are
still open; source/runtime ports alone do not complete M5.06 or the main goal.

The [0107 reporting package](0107-durable-audit-reporting.md) now completes its
application reference: immutable PostgreSQL sink/dual-store fixtures (`ca6e089`),
runnable command and role/restore runbook (`ab492ae`), and independent actual CLI
workflow/CI (`1b8e510`). Five dual-store fixtures prove durable acceptance, bounded
historical progress, replay after post-commit refusal/failed ack/timeout/abort,
least privileges, available source locks and immutable conflict refusal. The exact
CI command passes locally through setup, binding, step/continuous delivery, SIGTERM,
sanitized refusals and scoped cleanup. Final package checks on `1b8e510` pass
workspace all-target/all-feature check/Clippy, format, eight doctests, core dependency
inspection and all 22 selected runtime reporting/privacy/SDK tests. Python/TOML/
workflow and documentation-link checks pass. M5.06 reference implementation is
present; hosted CI, production sink/deployment/restore and user-deferred load
acceptance are not inferred. Reusable hosting, control-scope reconciliation,
remaining functional gaps and exact final whole-project verification remain open.
