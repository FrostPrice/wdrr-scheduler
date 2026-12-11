# Delivery scope and verification

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0004 — Branching and release strategy](#decision-0004)
- [0023 — Cargo workspace boundaries](#decision-0023)
- [0066 — Capability branch scope](#decision-0066)
- [0085 — Durable WDRR dispatch validation](#decision-0085)
- [0086 — Concurrent resilience drills](#decision-0086)
- [0087 — Main implementation completion](#decision-0087)
- [0094 — Main implementation before load validation](#decision-0094)
- [0109 — Library delivery scope](#decision-0109)
- [0110 — Library completion audit and verification contract](#decision-0110)
- [0111 — Consolidated documentation and module organization](#decision-0111)

<a id="decision-0004"></a>
## 0004 — Branching and release strategy

Status: Accepted; branch scope amended by [0066](#decision-0066).
Superseded by: none.

<a id="decision-0004-context"></a>
### Context

The scheduler is a Rust scaffold moving through implementation milestones. The
repository currently has `main` as its only long-lived branch and has no
released scheduler version to maintain. Milestones are acceptance boundaries;
each may require several independent changes. Numbered documents record design
and decision history separately from Git branches.

<a id="decision-0004-decision"></a>
### Decision

- `main` is the integration branch. Keep it passing the checks appropriate to
  the implementation stage and suitable for the next controlled deployment.
- Use short-lived branches for cohesive features or implementation outcomes,
  branched from `main` and merged through pull requests. A feature branch may
  include several related changes; it need not stop after a single small
  contract, file, or commit. A milestone is tracked in the plan and PRs; it
  does not get a long-lived branch collecting unrelated features.
- Keep commits small and buildable within that branch: one coherent change per
  commit, with a Conventional Commit subject. Split unrelated outcomes into
  separate branches; review each staged diff and relevant checks before
  committing.
- Do not maintain a permanent `develop` branch at this stage. Do not create a
  permanent `release` branch solely to represent the next milestone.
- Publish a tested release by tagging the exact commit chosen from `main`.
  Promote that commit through environments with deployment gates, rather than
  relying on environment branches.
- Create a temporary `release/<version>` branch only if a distinct release
  needs stabilization while work continues on `main`, or an older supported
  version needs fixes. Fixes made there must also reach `main`. Reassess the
  branch after the release or support window ends.
- Incomplete behavior can merge only when it is safe and disabled by default,
  hidden behind an explicit configuration or feature gate, and tested for its
  disabled path. A milestone becomes complete when its documented exit
  criteria pass, not when one branch is merged.

<a id="decision-0004-consequences"></a>
### Consequences

Focused feature PRs expose WDRR, transaction, and failure-handling changes to
review as a coherent implementation rather than an arbitrary series of tiny
branches. Small commits keep the work inspectable throughout. `main` remains
the shared integration point and release tags identify exact artifacts. A
release branch adds coordination only when two versions need separate work.

Parallel documentation branches may choose the same next document number.
Before merging, resolve the collision by assigning the later document the
next unused ID and updating links and the documentation index. Never renumber
a document already merged to `main`.

Rust CI checks are configured for pull requests into `main` and pushes to
`main`. Branch protection, deployment environments, and release automation
remain separate implementation tasks; this record does not claim those
controls are configured.

See the [AI branching guide](../../.github/agent-guides/branching.md) for the
working procedure and the [milestone plan](../0003-implementation-plan.md) for
acceptance criteria.

<a id="decision-0023"></a>
## 0023 — Cargo workspace boundaries

Status: Accepted initial split; expanded by 0043. Superseded by: none.

<a id="decision-0023-context"></a>
### Context

The single-package repository mixed transport-neutral contracts, pure WDRR
policy, PostgreSQL migrations and queries, and database integration tests.
Its production dependency graph included SQLx and Chrono even for users of
core contracts. Rearranging modules inside that package would improve file
navigation but would not isolate database dependencies or test ownership.
No application currently consumes the package, so there is no public import
path to preserve. The [workspace guide](../../.github/agent-guides/workspace.md)
identifies this dependency boundary as a reason to split.

<a id="decision-0023-decision"></a>
### Decision

- Use a virtual Cargo workspace root with two members under `crates/` and one
  root lockfile. `crates/` groups package roots; each member's Rust source
  stays in its own `src/` directory.
  [Cargo's workspace reference](https://doc.rust-lang.org/cargo/reference/workspaces.html)
  permits member paths such as `crates/*` and does not prescribe a directory
  name for members.
- `wdrr-scheduler-core` owns generic model, policy, and ports, organized under
  `model/`, `policy/`, and `ports/`. It has no SQLx, Chrono, PostgreSQL, Redis,
  HTTP, or application-domain dependency. Its integration tests exercise the
  core's public API and the small WDRR reference model.
- `wdrr-scheduler-postgres` owns migrations, SQLx admission and inspection
  adapters, database fixtures, and database integration tests. It depends on
  core; core does not depend on it. There is no root facade package. Consumers
  import contracts from `wdrr_scheduler_core` and PostgreSQL adapters from
  `wdrr_scheduler_postgres`.
- Run format, check, test, and Clippy across the workspace. Keep migrations
  relative to the PostgreSQL member's manifest and one `Cargo.lock` at the
  workspace root.

<a id="decision-0023-consequences"></a>
### Consequences

Core-only consumers do not resolve database dependencies. The database crate
owns its SQL and integration-test cycle. The split changes import paths and
package names without adding scheduling, rate, lease, or lifecycle behavior.
A runtime crate was added when the continuous outbox loop introduced Tokio
timing and shutdown orchestration; see [0043](runtime.md#decision-0043).

See the [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[workspace guide](../../.github/agent-guides/workspace.md).

<a id="decision-0066"></a>
## 0066 — Capability branch scope

Status: Accepted. Amends [0004](#decision-0004).

<a id="decision-0066-context"></a>
### Context

Small adapter branches have fragmented related operational work into too many
integration steps. Branch size should follow a useful capability rather than
the number of public types, adapters, or decision documents changed.

<a id="decision-0066-decision"></a>
### Decision

Start a branch from current `main` for a capability package with an explicit
acceptance checklist. Complete several related outcomes together when they
share an operational purpose and correctness boundaries. For example, partition
operational controls can include drain/resume, concurrency changes, inspection,
migrations, and the tests that prove their interaction with existing leases.
Do not stop at the first adapter or create a branch for each checklist item.

Keep commits small, coherent, Conventional, and buildable. Record final
milestone progress separately after completing the package. Split independent
capabilities, optional optimization, or unrelated invariants into other
branches. A milestone-wide branch is appropriate only when its remaining work
forms one bounded capability package, not merely because tasks share a number.

`main`, PR review, verification, release tags, and the prohibition on pushing
without authorization retain the rules in 0004. No permanent integration branch
is added. A branch is ready when its acceptance checklist passes; a milestone
is ready only when its exit criteria pass.

<a id="decision-0066-consequences"></a>
### Consequences

PRs can deliver larger useful capabilities while their commits preserve review
and debugging boundaries. State the package checklist and verification evidence
in the PR; report remaining milestone work without treating it as branch scope.

<a id="decision-0085"></a>
## 0085 — Durable WDRR dispatch validation

Status: Implemented test-only validation slice.

<a id="decision-0085-context"></a>
### Context

The core reference ring proves queue-local credit policy, while existing durable
checks cover individual transactions and small dispatch workflows. The roadmap
still calls for durable WDRR/FIFO/rate/failure evidence and measured dispatch
behavior before production cutover. Retention validation under 0084 is merged.

<a id="decision-0085-decision"></a>
### Decision

Add a test-only PostgreSQL/runtime validation package on its own capability branch.
Use real admission, audited queue controls, coordinator acquisition, preparation,
claim, attempt-start, retry, decline and success completion adapters. Compare
committed claims and persisted credit with a small independent arithmetic oracle
for finite FIFO queues under sequential immediate completion. Cover scan budgets
one and four, unequal weights, costs above quantum and mixed per-queue costs.
The oracle must not call WdrCredit or production selection helpers. Hand-checked
weighted prefixes keep the oracle accountable to the accepted policy.

Separate scenarios exercise held/future-retry/leased head isolation, capacity
refusal without speculative debit, competing coordinators and takeover while a
job lease remains valid, provider start-rate gating, and a shared tenant-user
start-rate race across two provider partitions. Fixtures may expire a coordinator
lease explicitly for deterministic takeover; normal lifecycle writes use ports.
Competing acquisitions may briefly cause preparation/claim lock refusals. The
race checks at most one returned/stored claim, then bounded progress by the
recorded owner; it does not require an immediate claim under lock contention.

Record bounded numeric dispatch/start/completion distributions and full synthetic
workflow duration. Dispatch includes coordinator/preparation/claim transactions,
continuations are counted separately, and claims alone never count as provider
starts. These are database attempt authorizations, not network-start timings or
external execution. No inferred production SLO, fairness outside eligible demand,
exactly-once external execution, new scheduler mode or worker-pool API is added.

<a id="decision-0085-acceptance-checklist"></a>
### Acceptance checklist

- [x] Independent finite-FIFO oracle with hand-checked weighted/cost prefixes.
- [x] Durable claim order, FIFO heads, deficit/funded state and counters agree
      with the oracle across cost/weight and bounded-scan cases.
- [x] Held, future retry and leased users do not hide eligible work or earn
      missed credit; rejected capacity does not debit a candidate.
- [x] Competing coordinators cannot both claim; takeover fences old scheduling
      authority while existing current-token job completion remains valid.
- [x] Provider spacing and cross-provider shared user-rate authorization remain
      atomic; failed starts retain normal decline/refund behavior.
- [x] Bounded synthetic baseline, reproducible commands and measurement limits.
- [x] Relevant regression checks and separately recorded milestone evidence.

<a id="decision-0085-consequences"></a>
### Consequences

This closes a specified validation slice, not every Milestone 3/7 exit criterion.
Long-running representative load, concurrent handler/worker throughput, numeric
fairness/service-level bounds and deployment failover acceptance remain separate.
Production contracts, schema, HTTP behavior and crate dependencies are unchanged
unless validation demonstrates a discrepancy requiring an explicit scoped fix.

Related: [0020](contracts.md#decision-0020),
[0013](contracts.md#decision-0013),
[0014](contracts.md#decision-0014),
[0045](runtime.md#decision-0045),
[roadmap](../0003-implementation-plan.md).


Reproduce the default and larger profiles using the
[baseline commands, captures and limits](../../crates/wdrr-scheduler-runtime/benchmarks/README.md).
They exercise tiny deterministic rings and do not close representative-load or
concurrent-worker production acceptance.

<a id="decision-0085-generated-scenarios-and-overlapping-worker-validation"></a>
### Generated scenarios and overlapping worker validation

Extend this same capability branch with bounded deterministic generated inputs
and actual overlapping ClaimWorker futures. No bundled worker-pool API or
production behavior is introduced.

- [x] Reuse the independent oracle comparison for generated unequal queue lengths,
      weights and per-job costs with reproducible seeds and scan budgets 1–4.
- [x] Bound case count, queue cardinality, FIFO length and execution duration;
      record seeds and inputs needed to reproduce failures.
- [x] Run real ClaimWorker/start/completion paths with channel-gated handlers,
      distinct worker identities, multiple active reservations and deliberately
      out-of-order completion.
- [x] Verify one leased head per user, no FIFO overtaking, bounded capacity,
      progress for another ready user while earlier handlers remain gated, exact
      counters and one terminal outbox intent per successful job.
- [x] Capture generated and controlled-worker results, rerun relevant regressions,
      and document eligibility and measurement limits. Gates model controlled
      handler behavior; they do not measure production provider throughput.

<a id="decision-0085-larger-rings-and-draining-populations"></a>
### Larger rings and draining populations

Extend the test-only oracle comparison to 8- and 32-user rings with unequal FIFO
lengths and costs. Compare identical input across scan budgets one and four as
queues drain, preserving exact claims, credit, FIFO and counters. These bounded
synthetic populations do not represent deployment traffic or sustained load.

- [x] Bound oracle visits and dispatch continuations using queue cardinality and
      the existing maximum head cost, rather than a three-user constant.
- [x] Verify both populations against the independent model and compare claim
      traces across budgets, including progress after short queues drain.
- [x] Record reproduction commands, PostgreSQL observations and regression checks.

<a id="decision-0085-empty-queue-reactivation"></a>
### Empty-queue reactivation

- [x] Drain and refill the same users through real admission, using new job IDs
      and continuing durable FIFO sequence numbers.
- [x] Compare each fresh wave with the independent oracle across scan budgets
      one and four; check empty credit reset, persisted weights, counters and
      terminal outbox totals without fixture scheduling-state writes.
- [x] Record bounded reproduction and verification evidence. This controlled
      sequential refill is not concurrent admission or sustained-load acceptance.

<a id="decision-0085-concurrent-admission-and-worker-execution"></a>
### Concurrent admission and worker execution

- [x] Admit successors behind a leased head, a new user, and work for a drained
      user while real channel-gated ClaimWorker futures remain active.
- [x] Race these admissions with a released worker's durable completion; verify
      FIFO sequences, no leased-head overtaking, and progress for other users.
- [x] Check capacity, exact queue/partition/global counters, empty credit reset,
      and one successful attempt/outbox intent per admitted job under scan
      budgets one and four, with bounded duration and no fixture state writes.
- [x] Record reproduction and regression evidence. Controlled overlap does not
      establish sustained throughput, continuously eligible fairness or SLOs.

<a id="decision-0085-same-queue-final-completion-and-admission"></a>
### Same-queue final completion and admission

- [x] Exercise admission before final completion, after final completion, and
      concurrently with final completion of the same user FIFO.
- [x] Repeat the boundary with real gated workers while another user stays
      leased, under scan budgets one and four; assert continued sequence/head,
      retained weight, exact counters and once-only success/outbox history.
- [x] Record bounded reproduction and regression evidence. Ordered controls
      cover both boundary states; concurrent polling does not force lock order.

<a id="decision-0085-bounded-sustained-producerworker-validation"></a>
### Bounded sustained producer/worker validation

- [x] Add a finite configurable workload with independent producers, one durable
      dispatch lane and bounded overlapping ClaimWorker futures on this branch.
- [x] Compare sparse and dense active subsets within the same registered-user
      cardinality, using fresh disposable databases and deterministic mixed costs.
- [x] Sample exact committed queue/partition/global invariants during work;
      verify FIFO handler entry, capacity and complete once-only terminal history.
- [x] Report operation latency, sampled PostgreSQL lock waits and client pool
      occupancy with explicit timing, sampling and workload limits.
- [x] Capture default and larger profiles, rerun relevant regressions, and record
      milestone evidence. Synthetic finite demand does not close production SLOs,
      fairness bounds, deployment failover, I/O or autovacuum acceptance.

<a id="decision-0085-repeated-load-comparisons"></a>
### Repeated load comparisons

- [x] Bound configurable trial count and alternate sparse/dense order between
      trials, retaining a fresh database and full invariant checks per profile.
- [x] Label every workload distribution and observation with trial and position;
      preserve individual distributions rather than pooling percentile samples.
- [x] Verify schedule/order and trial bounds without environment mutation; capture
      repeated baseline and constrained pool/worker/handler configurations.
- [x] Record reproducible commands, regressions and measurement limits. Repeated
      finite synthetic trials do not establish statistical or production SLOs.

<a id="decision-0085-larger-registered-populations-with-fixed-demand"></a>
### Larger registered populations with fixed demand

- [x] Add bounded registered-queue configuration, retaining the same active-user
      mapping and workload size for comparisons across inactive populations.
- [x] Verify inactive queue snapshots remain unchanged, setup history/sequence
      accounting is exact, and all existing workload invariants still hold.
- [x] Capture repeated 128- and 1,024-queue populations with identical workload
      settings and alternating profile order; label cardinality in observations.
- [x] Record setup/observer overhead and measurement limits. Population growth
      alone does not isolate production index performance or establish SLOs.

<a id="decision-0086"></a>
## 0086 — Concurrent resilience drills

Status: Implemented test-only validation package.

<a id="decision-0086-context-and-decision"></a>
### Context and decision

Decision 0080 covers isolated recovery fixtures and 0085 covers finite durable
claim validation. Add bounded concurrent admission/ClaimWorker drills on a
separate capability branch from main, without changing production contracts.

<a id="decision-0086-acceptance-checklist"></a>
### Acceptance checklist

- [x] Abort a handler future after committed attempt start while other workers
      and admissions progress; retain its lease until database-time expiry,
      recover once to retry-wait, reject the old token and finish FIFO safely.
- [x] Hand a live partition to a new coordinator during concurrent work; reject
      old preparation/claim authority while a current-token worker still finishes.
- [x] Terminate only a named test writer backend during a blocked admission,
      reconnect and retry identical input without quota, sequence or event growth.
- [x] Recount queue/partition/global state and terminal/outbox history, verify
      bounded capacity, per-user FIFO and once-only retry recovery under load.
- [x] Capture commands/results and relevant regressions, and record limitations.

<a id="decision-0086-fault-boundaries-and-consequences"></a>
### Fault boundaries and consequences

All drills refuse an existing test database and own disposable PostgreSQL 17
containers. Worker future cancellation models process loss after authorization;
it does not prove provider cancellation, exactly-once execution or a known
external result. Started retry recovery waits for natural database-time lease
expiry and preserves stable job identity. Coordinator expiry may be injected by
a scoped fixture write, as in 0080; production takeover uses the normal fenced
ports. Connection termination targets one dedicated application-name/PID in the
fixture database. It models client connection loss before commit, not database
restart, network partition, failover or ambiguous-commit coverage. Same-ID retries
remain required for uncertain real commits. No production SLO is established.

Related: [0080](runtime.md#decision-0080),
[0037](lifecycle.md#decision-0037),
[0026](postgres.md#decision-0026),
[0028](postgres.md#decision-0028),
[roadmap](../0003-implementation-plan.md).

<a id="decision-0086-interrupted-successful-completion-and-reconnect"></a>
### Interrupted successful completion and reconnect

- [x] Give a real worker a dedicated success-completion pool; terminate only its
      named backend while a control lock blocks completion before any commit.
- [x] Verify the worker reports completion Unavailable after its success result,
      retaining the started lease, FIFO head and unpublished terminal intent count.
- [x] Reconnect and complete using the original StartedAttempt/event, then close
      that pool and race matching replays through fresh connections. Require the
      same delivery/version and no handler replay, quota release or event growth.
- [x] Run foreground admission/worker regressions, capture results and document
      limits. Known pre-commit interruption plus post-commit replay does not prove
      an actual lost-commit-acknowledgement or database failover scenario.

<a id="decision-0086-committed-completion-with-a-suppressed-response"></a>
### Committed completion with a suppressed response

- [x] Wrap the real success-completion port in a test-only adapter that commits,
      records its receipt for the controller and returns Unavailable to the worker.
- [x] Verify the same worker error as pre-commit loss can accompany a succeeded
      job with cleared lease, one attempt/outbox intent and released reservations.
- [x] Retry through fresh connections with the original attempt/event; require
      matching delivery/version, no handler replay and no recovery transition.
- [x] Run existing drills/dispatch regressions, capture results and state the
      boundary: response suppression models ambiguity at the repository port,
      not an actual PostgreSQL protocol acknowledgement loss or failover.

<a id="decision-0087"></a>
## 0087 — Main implementation completion

Status: Library implementation verified; load and application acceptance remain separate.

<a id="decision-0087-context"></a>
### Context

The final implementation branch is `feat/main-implementation`. Existing durable
adapters and finite validation fixtures do not establish completion of the
[roadmap](../0003-implementation-plan.md). This checklist tracks remaining work
without treating production acceptance as a consequence of library tests.
User authorization keeps related implementation on this branch with small,
separate responsibility commits, overriding the usual separate-branch convention.

<a id="decision-0087-decision"></a>
### Decision

The user clarified library-only delivery in [0109](#decision-0109).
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
[0110](#decision-0110).

<a id="decision-0087-acceptance-checklist"></a>
### Acceptance checklist

User-directed sequencing in [0094](#decision-0094)
keeps main implementation and functional verification in this delivery; load-test
execution and workload/performance acceptance are deferred to a later phase.

- [x] Reconcile every required Milestone 0–7 item against current implementation
  and evidence; distinguish library deliverables from application-owned gates.
  See the [requirement inventory](../implementation-status.md); its partial/missing
  library rows remain required work. Application-owned deployment rows are not
  library completion gates under 0109.
- [x] Add bounded concurrent runtime orchestration with public API validation,
  overlapping real workers, capacity/FIFO checks, graceful shutdown and draining
  after errors. Preserve the sequential runner API.
- [x] Verify the named policy/lifecycle controls mapped in [0110](#decision-0110)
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

<a id="decision-0087-commit-boundaries-and-consequences"></a>
### Commit boundaries and consequences

Commit contracts before behavior, behavior with meaningful Rust tests, changed
live API workflows separately, and verified milestone evidence separately.
Inspect each staged diff. Do not push without authorization. Keep checklist items
open until their evidence has been inspected; this document does not declare any
milestone or production cutover complete.

<a id="decision-0087-current-evidence"></a>
### Current evidence

The [0107 reporting package](runtime.md#decision-0107) now completes its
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


The [runtime tracing feature](runtime.md#decision-0088) now provides opt-in async
operation spans with application-owned subscribers/exporters and no identity,
payload or error-body capture. Default runtime tests, feature-enabled capture,
worker/pool/outbox/recovery/retention tests and all-target Clippy pass. Core stays
free of telemetry dependencies. This completes tracing instrumentation, while
histograms, exporter wiring, dashboards and workload overhead validation remain
open under the broader observability acceptance item.


The [backoff package](lifecycle.md#decision-0089) now provides a validated pure
capped equal-jitter policy and an opt-in live-worker decisions adapter, with
application-owned randomness and unchanged durable retry checks. Public arithmetic,
adapter delegation and PostgreSQL readiness/budget/deadline tests pass. Transaction
deadlock retry and broader remaining policy controls are separate open work.


The [admission transaction retry integration](retries.md#decision-0090)
now retries only privately classified PostgreSQL known-abort errors under explicit
attempt/backoff/source configuration. Legacy construction and sanitized errors
are preserved. Injected-abort, exhaustion, nonretryable-error, dropped-backoff,
revalidation and actual engine serialization fixtures pass. Other durable writer
integrations remain open in the requirement inventory; this does not complete
transaction retry across the scheduler.


The [fenced dispatch retry extension](retries.md#decision-0091)
adds explicit known-abort retry to coordinator acquire/renew, bounded preparation
and claim. Original fences/candidates/tokens and visit budgets are revalidated;
rollback tests verify no extra fence, quantum, debit or reservation. Takeover,
hold/pause changes, dropped backoff and duplicate-token errors keep their normal
outcomes. Admission shares the private loop without behavior changes. Later
writer integrations remain open; this is not scheduler-wide retry completion.


The [worker handoff retry extension](retries.md#decision-0092)
now covers explicit known-abort retry for start, decline and renewal. Snapshot
fixtures and runtime tests preserve once-only marker/rates/refund/audit, stored
lease lifetime and the handler authorization boundary through faults and races.
The selected PostgreSQL/runtime suites, all-feature build/Clippy and documentation
checks pass. Completion/job-retry/lifecycle/control/publication/retention retry
integration and the other inventory requirements remain open.


The [worker outcome retry extension](retries.md#decision-0093)
now covers explicit known-abort retry for success/failure/started cancellation and
live retry. Original result/event/delay inputs survive internal retries; full
state snapshots, receipt/readiness checks and real runtime scenarios prove
once-only durable transitions without handler or delay-selection replay. The
selected functional PostgreSQL/runtime suites and all-feature/documentation
checks pass. Other lifecycle/reaper/control/publication/retention integration and
remaining main functionality stay open; load execution is deferred under 0094.


The [application lifecycle retry extension](retries.md#decision-0095)
now adds explicit known-abort retry to scoped/unscoped cancellation and individual
expiry candidates. Fresh locked revalidation preserves started-request semantics,
terminal receipts, FIFO/capacity and original audit/event inputs. Global/partition
expiry passes retain earlier commits on later failure. Functional regression
results are recorded in the milestone plan; other reaper/control/publication/
retention integrations and remaining inventory requirements stay open. Load
validation remains deferred under 0094.


The [lifecycle recovery retry extension](retries.md#decision-0096)
now configures per-candidate known-abort retry for all six recovery adapters.
Handoff shares expired-only decline; started retry computes fresh readiness;
terminal reasons share one locked transition without switching reason on retry.
Snapshots and fault/race fixtures preserve refunds, FIFO/capacity, event/audit and
earlier candidate/category commits. The configured runtime scenario also verifies
later-category exhaustion and a clean finishing pass. Selected functional suites
and workspace checks pass as recorded in the milestone plan. Control/publication/
retention retries and other inventory requirements remain open; load validation
is still deferred under 0094.


The [publication and retention retry extension](retries.md#decision-0097)
now retries outbox claim/ack writes independently without replaying the publisher,
and whole atomic retention passes with fresh time and blocker checks. Functional
fault/race fixtures preserve delivery fencing, complete scrub/audit rollback,
original identity and committed-only reports; actual runner composition preserves
shutdown and disabled-class boundaries. Selected checks and evidence are recorded
in the milestone plan. Administrative writer retry integration and remaining
inventory requirements stay open; load execution remains deferred under 0094.


The [queue and mode control retry extension](retries.md#decision-0098)
now adds explicit known-abort retries to hold/release, weight, pause/resume and
drain/resume. Original desired state and actor/reason survive retries while fresh
locks revalidate current values, maxima and mode exclusions. Fault/race fixtures
preserve live leases, FIFO, earned credit, counters and rates; audit reflects the
actual committed before/after change. Final regression evidence is recorded in
the milestone plan. Other administrative writer retries and remaining inventory
requirements stay open; load execution remains deferred under 0094.


The [provider policy retry extension](retries.md#decision-0099)
now adds explicit known-abort retry to rate, concurrency and unstarted-capacity
setters. Current anchors/slots, limits, usage and versions are reloaded under the
partition lock. Fault/race tests preserve start authorization and live reservations,
refuse newly invalid/busy requests, and audit actual committed before/after values
once. Regression evidence is recorded in the milestone plan. Retry wake,
provisioning/repair retry integration and remaining inventory requirements stay
open; load execution remains deferred under 0094.


The [conditional wake and provisioning retry extension](retries.md#decision-0100)
now retains exact original scope/observed version through wake retries and keeps
partition/global setup create-only. Fault/race fixtures preserve readiness-only
mutation, matching/conflicting creator semantics, audit scopes and admitted
runtime state. Scoped/flow/management and shared-loop regression evidence is
recorded in the milestone plan. Audited repair retry integration and remaining
main inventory requirements stay open; load execution remains deferred under 0094.


The [audited repair retry extension and writer audit](retries.md#decision-0101)
now completes explicit retry integration for current PostgreSQL application writers.
Head/queue/partition/global repair recounts under normal locks with original budgets,
no-op/refusal semantics and atomic actual correction/audit. Eight new fault/race
cases preserve credit rules, leases/other scopes and fresh membership after real
admission. The source audit traces all 31 writer/recovery modules, including
shared/delegated boundaries and exclusions. Selected repair/management/shared-loop
and workspace evidence is recorded in the milestone plan. M3.06 is implemented;
other main inventory and final verification requirements remain open. Load
execution stays deferred under 0094.


The [0102 shared user-rate package](operations.md#decision-0102) now has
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


The [0102 exact shared user-rate package](operations.md#decision-0102) now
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


The [0103 wake-advice package](runtime.md#decision-0103) now provides
public bounded read contracts and PostgreSQL timing observations using the shared
eligibility/blocker rules. Four new and four existing PostgreSQL cases prove
sample/time/deadline semantics and state preservation, including read-only access
under writer locks. The core consumer test, workspace Clippy and doctests passed.
Runner/pool wait integration and its deadline/floor/shutdown tests remain open;
this does not yet close M3.05 or the cache projection/rebuild requirements.


The [0103 wake-hint package](runtime.md#decision-0103) now completes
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


The [0104 cache projection package](runtime.md#decision-0104) now has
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


The [0104 cache package](runtime.md#decision-0104) is now implemented:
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


The [0106 telemetry package](runtime.md#decision-0106) now provides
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

<a id="decision-0094"></a>
## 0094 — Main implementation before load validation

Status: Accepted user-directed delivery sequence.

<a id="decision-0094-context"></a>
### Context

The user explicitly directed that load testing can happen later while the main
implementation goal continues. The roadmap and requirement inventory distinguish
library work from representative workload/SLO and production cutover acceptance,
but the branch checklist previously grouped load execution into the current
completion package.

<a id="decision-0094-decision"></a>
### Decision

Finish the required main library implementation and functional verification first.
Defer load-test execution, representative/stress workload runs, workload-derived
performance acceptance and load-related storage/vacuum/overhead validation to a
later phase. Do not run the dedicated dispatch/retention load benchmarks as a
prerequisite for the current main implementation delivery.

Keep required contracts, durable correctness, authorization, failure/replay,
concurrency, shutdown, regression, generated-artifact and live API checks in scope.
Finite synthetic correctness/race/failure fixtures remain functional verification;
they do not establish representative load or production performance acceptance.
The current outcome retry and response-loss checks retain that functional scope.

Do not remove/disable load fixtures, rewrite historical captures or declare load
criteria passed. Record exact functional test selections and exclusions; a
functional-only run must not be described as the full ignored/load suite. Existing
CI configuration is unchanged by this sequencing decision. Later load acceptance
must inspect actual workload inputs and measured results before production
cutover. No throughput/SLO figures or deployment defaults are invented here.

This defers load validation, not the remaining main implementation features in
[0087](#decision-0087) and the
[requirement inventory](../implementation-status.md). Other explicitly required
application/deployment acceptance remains tracked with its current ownership;
the load deferral does not imply production enablement or a completed release.

<a id="decision-0094-consequences"></a>
### Consequences

Current-phase completion is judged against implemented main functionality and
its required functional checks. Dedicated load runs and their acceptance evidence
remain open for the later validation phase, rather than blocking this delivery.
The core scheduler contract and runtime/schema behavior are unchanged.

<a id="decision-0109"></a>
## 0109 — Library delivery scope

Status: Accepted user-directed scope clarification.

<a id="decision-0109-decision"></a>
### Decision

Deliver the scheduler as a library. Standalone application hosting, deployment
assets, container/orchestrator templates, PgBouncer configuration and deployment
rehearsals are not required library deliverables or completion gates.

The user requested removal of the application-hosting work. Its 28 local commits
and pending generated workflows were removed from `feat/main-implementation`,
restoring the library tree at `215da14`. The removed hosting decision used number
0108; that number is retired rather than reused.

Preserve generic contracts, PostgreSQL adapters, runtime orchestration, optional
management/cache/telemetry interfaces, audit reporting and their existing library
tests. Applications supply hosting, process identities, credentials, pools,
provider integration and operational rollout decisions through these boundaries.
Existing library integration references remain optional examples.

Library correctness, supported feature combinations, regression coverage, API
contracts and final verification remain required. Load validation stays deferred
under [0094](#decision-0094). Application
deployment, provider canary, restore and rollback acceptance are the consuming
application's responsibility, not prerequisites for completing this library.

This clarification supersedes deployment-example requirements in the
[delivery checklist](#decision-0087),
[roadmap](../0003-implementation-plan.md) and
[inventory](../implementation-status.md). It changes no scheduling semantics.

<a id="decision-0110"></a>
## 0110 — Library completion audit and verification contract

Status: Implemented and verified library completion; load/application gates remain external.

<a id="decision-0110-scope"></a>
### Scope

Apply [0109](#decision-0109) to the existing roadmap without
removing required scheduling semantics. Keep deployment/application acceptance
outside library delivery and load/performance execution deferred under
[0094](#decision-0094).

This audit records implemented behavior, the closed coverage gaps and final
verification. Historical phrases such as “remaining job/policy controls” are not
an unlimited feature list and do not establish absent implementation.

<a id="decision-0110-required-control-surface"></a>
### Required control surface

The authoritative generated OpenAPI currently contains 31 operations: fifteen
reads and sixteen mutations. Inspect `management/src/openapi.rs`, the registered
router constructors and PostgreSQL implementations together, rather than treating
the spec alone as implementation evidence.

| Requirement | Existing implementation and evidence |
| --- | --- |
| Pause/resume and admission drain/resume | `partition/mode.rs`, management `controls.rs`, pause/drain PostgreSQL and HTTP tests (0060/0067/0071) |
| Queue hold/release and weight | `queue/hold.rs`, `queue/weight.rs`, management controls and tests (0054/0060/0071) |
| Provider interval, concurrency and unstarted cap | `partition/rate.rs`, `partition/concurrency.rs`, `partition/unstarted_capacity.rs`, controls/tests (0065/0067/0068) |
| Shared user interval at provider/tenant/namespace scope | `user_rate.rs`, independently authorized inspection/mutation routers and tests (0102) |
| Scoped job cancellation, expiry and future-retry wake | Scoped PostgreSQL ports, management `jobs/lifecycle.rs`/`jobs/retry_wake.rs` and tests (0070/0073/0074) |
| Queue/partition/global consistency checks and audited repair | PostgreSQL reconciliation/repair adapters, separate scoped/global permissions and tests (0076/0077) |
| Partition/queue/job/delivery/eligibility diagnostics | Bounded inspection ports, SQL predicates, registered views and tests (0061/0064/0069/0072/0078) |
| Global outbox observation and metrics | Independent authorizers, bounded observations, no publication authority (0075/0079) |

No named baseline control above is missing. New terminal replay, bulk state edits,
quota/timing mutation or publication-flag commands must not be invented to satisfy
an unspecified TODO. They require their own accepted semantics and scope; this
audit neither implements nor claims them. Quarantine remains optional under 0083.

<a id="decision-0110-correctness-and-failure-coverage"></a>
### Correctness and failure coverage

Existing finite suites cover the independent WDRR oracle/generated inputs,
overlapping workers, FIFO/capacity/rates, coordinator takeover, old-token refusal,
connection/response loss, known-abort retry, cancellation/expiry races, outbox
replay, retention concurrency and PostgreSQL/Redis fallback. Decisions 0084–0086
and 0090–0107 identify the precise fault/model limits. Broader workload/SLO claims
and unbounded random combinations are not inferred from those fixtures.

The audit identified one explicit roadmap item needing a composed regression:
with provider concurrency
and unstarted capacity both one, a lost unstarted or committed-start worker must
retain capacity until normal recovery, then permit another ready user and FIFO
successors to progress. Verify natural PostgreSQL time expiry, late-token refusal,
attempt/rate semantics, once-only recovery, final counters and outbox. Existing
concurrency-one worker tests prove isolated retention; other composed recovery
drills use higher concurrency. Keep this regression in library tests, not a host.

The two `claim_worker` regressions are now implemented and passed in a targeted
real PostgreSQL run: `single_slot_lost_handoff_recovers_other_user_and_fifo_successors`
and `single_slot_lost_started_worker_recovers_other_user_and_fifo_successors`.
`cargo nextest run -p wdrr-scheduler-runtime --test claim_worker --run-ignored only
--test-threads 2 -E 'test(single_slot_)'` ran two tests successfully (18 unrelated
tests filtered out). The started case waits for the existing 30-second lease;
the 60-second poll timeout guards deadlock rather than asserting a recovery SLO.
Both check unchanged provider/user start slots, preserved head/attempt/pending
state, once-only recovery, stale-token refusal, another user followed by FIFO
successors, three successful handler calls/events and zero final reservations.
This targeted evidence does not replace the final complete suite.

<a id="decision-0110-requirement-to-fixture-audit"></a>
#### Requirement-to-fixture audit

These coverage boundaries were matched against the applicable fixtures in the
final default/all-feature runs below. Their finite fault/model limits remain.

| Required property | Concrete evidence to run and inspect |
| --- | --- |
| Bounded credit, weighted/cost progress and scan continuation | Core `wdrr_reference` checks all 144 two-queue weight/cost combinations for 100 claims; runtime `durable_dispatch_postgres` compares an independent arithmetic oracle, default eight seeded generated cases and scan budgets 1–4. Hand-checked prefixes validate the oracle. |
| FIFO and independent progress with overlapping workers/admission | Runtime `durable_dispatch_postgres`, `partition_runner` and `concurrent_resilience_postgres`; compare heads, leases, counters and terminal history, including reordered completion and drained queue reactivation. |
| Coordinator takeover and stale job authority | PostgreSQL `coordinator_postgres`, claim/start/renewal tests and runtime takeover drills; takeover does not invalidate a live current-token completion. |
| Shared rate and capacity ceilings | PostgreSQL attempt-start, provider concurrency/unstarted-cap, shared user-rate and claim-capacity tests; runtime cross-provider start contention and capacity-refusal oracle cases. |
| Lost workers, timeout and shutdown | Runtime `claim_worker`, `recovery_runner`, `partition_runner` and concurrent resilience fixtures; the new single-slot cases compose natural expiry, stale-token refusal and all remaining FIFO work. |
| Atomic terminal effects and competing commands | PostgreSQL completion, cancellation, expiry, retry and terminal-recovery fixtures, including rollback on outbox failure and idempotent concurrent repeats. |
| Bounded conflict retry without duplicate durable effects | 0090–0102 writer/recovery fixtures, including real admission serialization conflict, both injected known-abort codes, exhaustion, drop and fresh-state races. Injected codes are not an engine deadlock-cycle proof. |
| Uncertain publication and completion response | Outbox dispatcher/runner plus concurrent resilience fixtures; committed-response suppression is a port-level fault model, not physical wire acknowledgement loss. |
| Retention safety and resumability | PostgreSQL `retention_postgres` and runtime `retention_runner`: bounded scrub, preserved active/unpublished work and identity, retries after scrub, competing writers and dropped passes. Dedicated retention load trials remain excluded. |
| Cache loss, stale advice, fallback and rebuild | Cache `redis_store`, `redis_layers` and PostgreSQL composition fixtures: real Redis expiry/outage/exact-key loss, source errors, version floors, current fenced claim/start gates and continuous polling. |
| Bounded observations, authentication and exact-scope authorization | Management router/PostgreSQL fixtures and saved live collection, with independent partition/job/global/outbox/capacity/metrics/shared-rate permissions and no read authority to execute. |
| Optional observability and reporting integration | Runtime tracing/telemetry/reporting tests, two-store reporting fixtures and reference validators; finite local counters/exports do not establish production liveness, storage durability or latency SLOs. |

M3.07's former “broader randomized failure/cache/load properties” does not name
an additional functional invariant. Its required shares/FIFO/rates/deficit
properties map to the finite reference/generated checks and composed races above;
cache failure properties have their own real integration fixtures. This audit
does not promise exhaustive interleavings or turn deferred load acceptance into
a library gate.

<a id="decision-0110-final-acceptance-evidence"></a>
### Final acceptance evidence

The initial default functional baseline ran 600 tests: 588 passed and 12 failed.
Every failure occurred in legacy fault setup that tried to drop `scheduler_audit`,
which the 0107 reporting ledger now references. The command under test was never
reached. Replacing all twelve drops with the shared fixture's insert-rejecting
trigger preserves schema/capture and the original error/rollback assertions.
The targeted rerun passed all eleven affected PostgreSQL tests across eight
binaries and the management capacity HTTP test. No production schema, adapter or
retry behavior changed. Fresh full-suite results are recorded below.

An all-feature compilation overlapped a commit hook's temporary unstaged-change
stash and was explicitly stopped, along with its waiting verification batch.
It is not acceptance evidence; full verification must use the stable committed
fixture repair. The successful targeted single-slot and rollback runs above used
their intended source trees.

The clean `a6afd9b` matrix passed all 602 default and 623 all-feature functional
tests, live HTTP (164 requests/718 assertions), reference validators and static
checks. The additional tracing-only runtime run passed 89/90: its hinted pool
drain fixture asserted a hint read after allowing a fixed 200-millisecond future
readiness window to elapse during setup/scanning. All drain/state/replay assertions
had passed; hint reads are advisory and legitimately unnecessary once work is due.
The fixture now waits for an actual PostgreSQL hint observation with zero handler
calls before releasing readiness. The sequential fixture uses the same handshake
and then retains a real database-time retry delay. Existing drain, FIFO, counter,
replay and hint-read assertions remain. All nine affected integration tests passed
with tracing enabled after this repair. Production runtime code is unchanged;
the final matrix below was repeated after committing this fixture repair.

The subsequent `a3a480a` matrix passed all 22 stages, including 602 default,
623 all-feature and 90 tracing-only tests. A final fixture audit then tightened
the handshake precondition: the initial ten-minute readiness hold stays inside
the synthetic one-hour business deadline, and both fixtures require a complete
future timed hint before releasing work. An empty-advice fallback cannot satisfy
that assertion. All nine affected tracing-enabled integration tests passed with
this stronger condition. This changes test setup/assertions only; final matrix
evidence must use the committed version of this coverage strengthening.

- Default and all-feature functional workspace suites, including PostgreSQL,
  explicitly exclude `dispatch_load_postgres` and `retention_load_postgres`.
- Validate Redis-feature PostgreSQL/cache composition with at most four containers;
  retain two-slot reporting fixture weights and cache compound-fixture limits.
- Check default/optional feature boundaries, empty core normal dependencies,
  formatting, Clippy and doctests.
- Check generated OpenAPI/collection drift and run the existing library management
  HTTP fixture/collection; do not recreate the removed application host.
- Inspect required finite failure/maintenance cases, public configuration/docs and
  links, then update the inventory/checklist with actual results and limitations.

The source/test audit and completed matrix below close the in-scope library
checklist. Deferred load and application acceptance remain explicitly open.


<a id="decision-0110-verified-final-matrix"></a>
### Verified final matrix

All 22 verification stages returned zero on clean implementation/test commit
`66d8d79afce259f4b808f05285c81404e373d793`.
The final documentation commit changes only Markdown; runtime,
schema, tests, feature configuration, generated contracts and validation scripts
remain identical to this verified commit. Local toolchain: Rust 1.97.1, Cargo
1.97.0 and Postman CLI 1.75.0; PostgreSQL fixtures use disposable PostgreSQL 17.
Hosted CI was not triggered, and no push, merge or publication was performed.

| Gate | Verified result |
| --- | --- |
| Default workspace functional suite | 602 passed, zero failures; two load binaries filtered out. |
| All-feature workspace functional suite | 623 passed, zero failures; includes real PostgreSQL/Redis composition and telemetry; two load binaries filtered out. |
| Tracing-only runtime functional suite | 90 passed, zero failures; runtime dispatch load binary filtered out. |
| Independent feature boundaries | Runtime library default/tracing/telemetry and cache library default/Redis all compile independently of dev-feature unification. |
| Core dependency boundary | `cargo tree -p wdrr-scheduler-core --edges normal` contains only core itself: zero normal dependencies. |
| Clippy | Workspace all-target checks pass with `-D warnings` in default and all-feature modes. |
| Doctests | Workspace default: 6 passed; all-feature: 8 passed; tracing-only runtime: 2 passed. |
| Format and patch hygiene | Workspace rustfmt check and `git diff --check` pass. |
| OpenAPI/collection drift | Generated spec and local v3 collection checks pass; 31 operations and fifteen router profiles remain unchanged. |
| Collection structure | 164 requests lint with zero errors and warnings. |
| Live management HTTP | Real PostgreSQL/loopback fixture: 164 requests and 718 assertions pass; exact shared-rate audits verified, with no extra audits from repeats/denials. No cloud results published. |
| Telemetry reference | Actual stdout SDK and finite OTLP/Collector/Prometheus/Grafana pipeline pass: exact count/buckets/resources, three traces, two dashboards and nineteen queries; unavailable-exporter teardown checked. |
| Reporting reference | Actual independent source/reporting PostgreSQL stores pass CLI guard/setup/binding/delivery, immutable replay/conflict and SIGTERM checks. |
| Documentation | All 83 inventory requirement IDs retained; local link targets checked across 127 active Markdown documents; application/deferred/optional work stays explicit. |

The selected functional suites report no skipped tests. Filtered load binaries
are excluded before execution and are not included in those selected counts.
The matrix preserves reporting fixture weights and bounds Docker concurrency:
workspace default/tracing use four test threads; the all-feature workspace uses
two, including compound PostgreSQL/Redis fixtures. These are functional bounds,
not workload, latency, recovery or durability SLO evidence.

Reproduce the functional suites:

```sh
cargo nextest run --workspace --all-targets --run-ignored all --test-threads 4 --no-fail-fast -E 'not binary(dispatch_load_postgres) and not binary(retention_load_postgres)'
cargo nextest run --workspace --all-targets --all-features --run-ignored all --test-threads 2 --no-fail-fast -E 'not binary(dispatch_load_postgres) and not binary(retention_load_postgres)'
cargo nextest run -p wdrr-scheduler-runtime --all-targets --features tracing --run-ignored all --test-threads 4 --no-fail-fast -E 'not binary(dispatch_load_postgres)'
```

Reproduce the historical artifact and integration checks from the verified
revision. [0114](management.md#decision-0114) documents the current API checks.

```sh
cargo run -p wdrr-scheduler-management --example export_openapi -- --check
python3 scripts/generate-management-collection.py --check
postman collection lint postman/collections/partition-management
python3 scripts/check-management-contract.py
python3 scripts/check-telemetry.py --stdout
python3 scripts/check-telemetry.py --docker
python3 scripts/check-audit-reporting.py --docker
```

Reproduce compiler/documentation boundaries:

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --doc
cargo test --workspace --doc --all-features
cargo test -p wdrr-scheduler-runtime --doc --features tracing
cargo check -p wdrr-scheduler-runtime --lib
cargo check -p wdrr-scheduler-runtime --lib --features tracing
cargo check -p wdrr-scheduler-runtime --lib --features telemetry
cargo check -p wdrr-scheduler-cache --lib
cargo check -p wdrr-scheduler-cache --lib --features redis
cargo tree -p wdrr-scheduler-core --edges normal
cargo fmt --all -- --check
git diff --check
```

Representative load/performance/storage validation remains deferred under 0094.
Applications still own operational profiles, provider clients/timeouts/idempotency,
credentials, pools, hosting, deployment/failover/restore/canary/rollback acceptance
and production approval under 0109. No application result, external exactly-once
execution, production SLO or exhaustive-interleaving proof is inferred from these
finite library checks. Optional quarantine/successor release and partitioned
scheduling remain future capabilities rather than unfinished baseline work.

<a id="decision-0111"></a>
## 0111 — Consolidated documentation and module organization

Status: Accepted.

### Context

Incremental capability records had grown into more than a hundred individual
files, with repeated progress reports in the overview, roadmap and agent guides.
Readers had to reconcile historical statements to find current behavior.

### Decision

Keep the architecture baseline and active design as the contract. Keep one
concise roadmap and a requirement inventory for implementation evidence. Collect
numbered decisions by topic, preserving each ID as an explicit anchor and
updating repository links. Original file revisions remain in Git history;
existing external links to deleted filenames may need the new topic/ID target.
New decisions receive the next unused ID within the relevant topic collection.
This amends the individual-file convention in the original branching guidance.

Entry points summarize responsibilities and link to evidence. Agent guides
explain working conventions rather than repeating capability progress. Internal
modules follow cohesive contract areas and retain existing public reexports.
Management wire DTOs are grouped by partition, policy, jobs, outbox,
reconciliation and errors; their serialization and OpenAPI contract are unchanged.

### Acceptance checklist

- [x] Consolidate decision files and replace incremental milestone narration.
- [x] Update local links and explicit ID/heading anchors.
- [x] Keep library guarantees and deferred acceptance scope intact.
- [x] Verify module extraction with management tests and generated-contract drift checks.
- [x] Keep changes on the cleanup branch; do not push or merge.

### Consequences

Decision history remains detailed, but current readers start with the short
navigation guide and active design. Topic collections can contain superseded
statements; their recorded status and later amendments remain significant.

### Verification evidence

Cleanup validation on `refactor/repository-cleanup`:

- `cargo test -p wdrr-scheduler-management --all-targets` passed the ordinary
  management suite; database-dependent tests remained ignored.
- `cargo clippy -p wdrr-scheduler-management --all-targets -- -D warnings` passed.
- `cargo fmt --all -- --check` and `git diff --check` passed.
- `cargo run -p wdrr-scheduler-management --example export_openapi -- --check`
  and `python3 scripts/generate-management-collection.py --check` passed;
  generated API artifacts remain unchanged.
- Local Markdown target/anchor inspection found no broken links. Content
  comparison against the branch base confirmed preservation of all 106 moved
  decision records, ignoring heading depth and rewritten link destinations.
- All 63 DTO declarations/implementations match the former module apart from
  whitespace and module imports.

This cleanup did not rerun PostgreSQL/Redis fixtures, live API workflows,
full-workspace suites or load/performance/storage acceptance. It changes no
scheduling transactions, migration contents or HTTP behavior.

### Domain module follow-up

The workspace review found related operations scattered across flat module
lists. Queue controls now have a queue directory, with similarly cohesive
partition, dispatch, lifecycle, recovery and outbox groups in core ports and
PostgreSQL. Runtime groups partition orchestration and worker execution;
management groups scoped job routes and conversions. Cache already has compact,
separate responsibilities and a codec directory, so no extra nesting is needed.
Shared reconciliation, policy result types and user rates retain their broader scope.

This follow-up is an internal organization change. Public crate-root imports,
SQL transactions and migrations, router constructors, generated HTTP contracts,
feature gates and fixed tracing targets must remain unchanged. No new crates,
dependencies or scheduling abstractions are introduced.

Acceptance checklist:

- [x] Group queue hold, weight, repair and head repair under a queue module.
- [x] Apply justified groupings after reviewing all five workspace members.
- [x] Preserve public exports, implementation bodies, embedded SQL and tracing targets.
- [x] Update current module conventions, design and source references.
- [x] Verify default/all-feature builds, workspace tests, doctests, lints and API drift.
- [x] Run representative queue PostgreSQL fixtures; keep load acceptance deferred.
- [x] Keep local coherent commits on the cleanup branch without pushing or merging.

Source review confirmed the existing implementation bodies in 72 moved files
match the baseline apart from imports and explicit tracing metadata. The mixed
policy-control file was split into unchanged queue-weight, partition-mode and
shared-result declarations. Crate-root export names match the baseline in all
five members (core 329, PostgreSQL 47, runtime 34, management 46, cache 26).
The tracing regression additionally asserts the original operation targets.

Follow-up verification (implementation commit `a16cf22`):

- Default and all-feature `cargo check --workspace --all-targets` passed.
- `cargo nextest run --workspace --all-targets --all-features`: 248 passed,
  383 ignored/skipped. A sandbox-denied loopback listener interrupted the first
  attempt; the complete rerun with local socket access passed.
- Default runtime library, `claim_worker`, `partition_runner` and `wake_hints`:
  17 passed, 28 ignored/skipped.
- `cargo test --workspace --doc --all-features`: eight doctests passed.
- Queue PostgreSQL coverage: 31 distinct fixtures passed across
  `queue_hold_postgres`, `policy_control_postgres`, `head_repair_postgres`,
  `queue_repair_postgres`, `queue_control_retry_postgres` and
  `queue_repair_retry_postgres`. The initial four-thread run passed 13 cases,
  then three container-startup timeouts interrupted it before 15 other cases
  ran. After compilation finished, those three and the 15 unrun cases passed
  with `--test-threads 1`; no fixture or timeout settings were changed.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`,
  formatting, staged/working diff whitespace checks, generated OpenAPI and
  collection checks, and static telemetry-reference validation passed.
- Local Markdown links/anchors and fully qualified moved source references
  resolve. Source audit confirms unchanged implementation bodies and public
  export names; no migrations, SQL, Cargo manifests or generated API files changed.

Dedicated load/performance/storage acceptance remains deferred under 0094.
This follow-up does not rerun the full ignored PostgreSQL/Redis matrix, live
HTTP workflows or application telemetry/reporting deployment references.
