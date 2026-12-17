# Runtime, caching and telemetry

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0043 — Continuous outbox publisher runtime](#decision-0043)
- [0044 — Single-claim worker execution](#decision-0044)
- [0045 — Bounded partition dispatch step](#decision-0045)
- [0046 — Sequential partition claim and worker runner](#decision-0046)
- [0047 — Continuous bounded lifecycle recovery](#decision-0047)
- [0080 — Operational metrics and recovery drills](#decision-0080)
- [0088 — Opt-in runtime tracing](#decision-0088)
- [0103 — Bounded dispatch wake hints](#decision-0103)
- [0104 — Recoverable non-authoritative cache projections](#decision-0104)
- [0105 — Monotonic application clock boundary](#decision-0105)
- [0106 — Application-owned runtime telemetry and dashboards](#decision-0106)
- [0107 — Durable audit reporting delivery](#decision-0107)
- [0118 — Continue polling after unavailable worker writes](#decision-0118)

<a id="decision-0043"></a>
## 0043 — Continuous outbox publisher runtime

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0043-context"></a>
### Context

The PostgreSQL dispatcher claims, publishes, and acknowledges one outbox
event per call. Applications need a stoppable polling loop without adding a
message transport or process lifecycle to the generic core or the durable
adapter crate. Tokio timing and shutdown coordination form a concrete runtime
dependency boundary.

<a id="decision-0043-decision"></a>
### Decision

- Add `wdrr-scheduler-runtime` as a third workspace member. It depends on
  core ports and the PostgreSQL adapter; neither depends on runtime. This
  extends the initial two-crate graph in [0023](delivery.md#decision-0023).
- `OutboxRunner` repeatedly calls the existing one-event dispatcher. It
  immediately checks for another event after a publication, polls after a
  configurable idle delay, and waits a configurable retry delay after a
  publication failure, lost claim, database outage, or dispatch timeout.
  Corrupt durable rows and invalid leases stop the runner with an error.
- The caller supplies a whole-microsecond claim lease, a shorter dispatch
  timeout, positive poll delays, an application `OutboxPublisher`, and a Tokio
  watch shutdown signal. A shutdown waits for the current dispatch to finish
  or time out; a dropped signal sender also stops the loop. Applications may
  run several independent lanes for concurrency.
- A timed-out dispatch may already have reached the transport. PostgreSQL
  retains its claim until lease expiry, then retries the same committed body
  and delivery ID. The loop does not create a new event or acknowledge a
  timed-out claim.

Database tests cover retry after publication failure, acknowledgement before
shutdown, and a stalled publisher whose timed-out claim remains unpublished.

<a id="decision-0043-consequences-and-remaining-work"></a>
### Consequences and remaining work

The runtime can continuously drain durable outbox work while replicas share
the same claim fence. There is no bundled transport, executable service,
poison-event policy, retention policy, or provider worker loop. Applications
must choose timing values and make consumers idempotent by delivery ID.

See [outbox dispatch](lifecycle.md#decision-0035),
[publisher boundary](contracts.md#decision-0008), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0044"></a>
## 0044 — Single-claim worker execution

Status: Accepted Milestone 4 implementation slice; cancellation behavior
amended by [0050](lifecycle.md#decision-0050) and
[0051](lifecycle.md#decision-0051). Superseded by: none.

Amended by [0081](lifecycle.md#decision-0081) for
application timeout ownership and the handler-budget naming contract.

<a id="decision-0044-context"></a>
### Context

PostgreSQL already fences attempt start and lifecycle transitions, and the
core exposes an application handler. A runtime handoff must call the handler
only after the attempt-start transaction commits, then persist the returned
outcome without guessing the result of a timed-out external call.

<a id="decision-0044-decision"></a>
### Decision

- `ClaimWorker::execute` accepts one already committed `ClaimedJob`. Claim
  polling, coordinator lease ownership, and worker scaling remain separate.
  The caller supplies the same `ExecutionTiming` handler timeout used for
  claim and an application `JobHandler` and `WorkerDecisions` implementation.
- The worker calls fenced attempt start before invoking the handler. A stale
  or ambiguous start never invokes it. An ordinary prestart block promptly
  declines the lease. An unstarted cancellation now terminalizes the lease
  immediately; an older persisted request remains recoverable.
- The handler runs outside any PostgreSQL transaction under a Tokio handler
  timeout. A timeout leaves the started lease and reservation unchanged for
  fenced recovery because the external result is uncertain.
- Applications configure and catch provider-client timeouts inside the handler,
  choosing generic retryable or terminal failure when appropriate. Returning
  such an outcome before the outer budget expires uses the normal fenced path,
  rather than waiting for lease recovery. The scheduler does not inspect the
  provider's transport error.
- Applications encode success and failure events and choose a positive retry
  delay through `WorkerDecisions`; the runtime chooses no event format,
  provider transport, or numeric backoff. Success and terminal failure use
  fenced completion and transactional outbox. Retryable results use the
  fenced retry adapter when another attempt fits the policy. An exhausted
  attempt becomes terminal failure. Deadline, cancellation, stale-token, and
  repository-error outcomes retain their durable lease/recovery semantics.
  A non-success result with a requested cancellation now calls the fenced
  [acknowledgement adapter](lifecycle.md#decision-0051).
  Confirmed success remains success despite an earlier request.
- Prompt decline now rejects a lease with `cancellation_requested`, including
  an older request racing with an earlier noncancellation start block. Otherwise it
  could return a nonclaimable job to `pending` with no leased cancellation
  path. The job stays leased for the cancellation reaper.

<a id="decision-0044-consequences-and-remaining-work"></a>
### Consequences and remaining work

One claimed job can be executed and resolved through durable adapters. A
application retry jitter and event catalog, and
provider-specific idempotency handling remain open. The handler may use the
stable job ID as the provider idempotency key where supported. A timed-out
call can still complete externally and later be repeated; consumers must
handle that uncertainty.

PostgreSQL tests cover start-before-handler ordering, success and failure
outbox transitions, retry and exhausted budget, prestart decline, cancellation
request preservation, and handler timeout.

See [attempt-start boundary](contracts.md#decision-0019),
[worker retry](lifecycle.md#decision-0042), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0045"></a>
## 0045 — Bounded partition dispatch step

Status: Accepted implementation slice.

<a id="decision-0045-context"></a>
### Context

The PostgreSQL coordinator lease, ring preparation, and claim transactions
exist independently. A caller needs one fenced operation to connect them
without interpreting an exhausted ring scan as an idle partition.

<a id="decision-0045-decision"></a>
### Decision

`wdrr-scheduler-runtime::PartitionDispatch::dispatch_once` acquires or extends
the partition coordinator lease, prepares at most the supplied positive number
of ring visits, then claims at most one provisional candidate with the same
coordinator fence. The caller supplies a ready worker and a fresh unique lease
token for each claim opportunity. Coordinator IDs must identify distinct
coordinator instances. The PostgreSQL transactions remain authoritative for
fencing, candidate validity, capacity, rate opportunity, and durable WDRR
state.

An exhausted visit budget or stale candidate returns `Continue`, so the caller
can promptly continue the ring walk. `NoActiveQueue` is reserved for an
authoritative ring walk with no active queue. Lease contention, a stale fence,
partition unavailability, capacity, and rate unavailability remain distinct.
An error from claim may represent an uncertain commit; the caller must not
reuse its token for a different claim.

<a id="decision-0045-consequences"></a>
### Consequences

This step does not start an attempt, invoke a provider, or charge start-rate
slots. A continuous dispatcher still needs worker readiness, token generation,
polling and wake-up policy, cancellation, and bounded concurrency. The
single-claim worker in [0044](#decision-0044) handles a returned
claim. The ring and claim guarantees remain in
[0027](postgres.md#decision-0027) and
[0028](postgres.md#decision-0028).

<a id="decision-0046"></a>
## 0046 — Sequential partition claim and worker runner

Status: Accepted implementation slice.

<a id="decision-0046-context"></a>
### Context

The bounded [partition dispatch step](#decision-0045) and
[single-claim worker](#decision-0044) require application
orchestration to poll, resume bounded scans, and avoid claims without a ready
worker.

<a id="decision-0046-decision"></a>
### Decision

`PartitionRunner` operates one worker lane for one partition. The caller
supplies the PostgreSQL-backed dispatch and worker adapters, a worker ID, a
token source that returns a fresh globally unique token on every call, and
positive dispatch timeout and poll delays. The dispatch timeout must be less
than the coordinator lease. A timed-out dispatch may have committed a claim;
the next iteration always uses a new token and expired handoff recovery owns
any abandoned lease.

The runner dispatches again only after the current `ClaimWorker` returns.
`Continue` resumes promptly, with a bounded number of immediate continuations
before an idle delay so blocked active queues do not cause an unbounded busy
loop. Empty or rate-blocked scans use the idle delay; coordinator contention,
capacity contention, partition unavailability, and transient database errors
use the retry delay. Inconsistent durable state stops the runner. A worker
error stops the lane and leaves any durable lease for recovery, subject to
the storage availability amendment in [0118](#decision-0118).

A Tokio watch signal stops polling between dispatches or after the current
worker completes. If shutdown is observed after a claim returns and before
worker execution, the runner [declines the unstarted claim](lifecycle.md#decision-0054)
and exits. The runner does not cancel a provider call on shutdown.
The worker bounds the handler call with its handler timeout; database calls
need operational connection and query timeouts configured by the application.

<a id="decision-0046-consequences"></a>
### Consequences

The runtime now provides a continuous, sequential claim and worker loop.
Applications may run multiple independent lanes when they supply ready worker
identities and unique coordinator identities. PostgreSQL remains the source of
truth for fairness, capacity, rate, and leases. There is no bundled process,
worker pool, wake-hint channel, token generator, recovery service loop, or
deployment timing default. Milestone 0 still owns numeric operational values.

<a id="decision-0047"></a>
## 0047 — Continuous bounded lifecycle recovery

Status: Accepted implementation slice.

<a id="decision-0047-context"></a>
### Context

PostgreSQL exposes bounded, fenced operations for expired handoffs, unleased
jobs, expired started attempts, exhausted attempts, leased deadlines, and
leased cancellation requests. Applications need a stoppable loop to invoke
them regularly after worker failures or missed automation.

<a id="decision-0047-decision"></a>
### Decision

`wdrr-scheduler-runtime::RecoveryRunner` executes at most one caller-bounded
batch for each category per cycle. It checks requested leased cancellation,
leased business deadline, expired unstarted handoff, unleased business
deadline, exhausted started lease, insufficient retry window, then
remaining-budget started lease. Each
PostgreSQL adapter independently rechecks eligibility and lease authority, so
multiple replicas may run recovery concurrently.

The caller provides retry policy, a positive started-attempt retry delay,
reason-specific outbox events and body limit, batch size, cycle timeout, and
positive busy, idle, and transient-error delays. A cycle that changes work
waits the busy delay; an empty cycle waits the idle delay. Transient database
errors and cycle timeouts wait the retry delay. Invalid durable state and
invalid event or retry inputs stop the loop for operator attention. A Tokio
watch signal stops between cycles or during a delay. If a cycle times out,
some transactions may already have committed; subsequent cycles safely
recheck durable state.

<a id="decision-0047-consequences"></a>
### Consequences

Recovery no longer depends on an application manually invoking each adapter.
This loop does not own a process, derive application events, choose deployment
defaults, or change the transaction boundaries documented in
[0031](postgres.md#decision-0031),
[0036](lifecycle.md#decision-0036),
[0037](lifecycle.md#decision-0037),
[0038](lifecycle.md#decision-0038),
[0048](lifecycle.md#decision-0048),
[0039](lifecycle.md#decision-0039), and
[0041](lifecycle.md#decision-0041). A timeout may leave a partial
cycle, but each completed transition remains atomic with its counters and
outbox record.

<a id="decision-0080"></a>
## 0080 — Operational metrics and recovery drills

Status: Implemented Milestone 5 operational metrics and fixture recovery drills.
Extends [0079](operations.md#decision-0079) on the existing
operations capability branch.

<a id="decision-0080-decision"></a>
### Decision

Add an opt-in `operational_metrics_router` exposing `GET /metrics` in Prometheus
text 0.0.4. A separate global `MetricsAuthorizer` verifies credentials and grants
visibility across the explicitly configured partitions, global outbox, and shared
process-local recovery observations (which may span other partitions). Other
partition/job, capacity, or outbox grants imply no metrics permission. Authorization
precedes query validation and storage. Queries are closed: no request parameters.
Errors retain sanitized JSON, no-store, and Bearer challenge; successful scrapes
use `text/plain; version=0.0.4; charset=utf-8` and no-store.

Configuration fixes at most sixteen unique partition targets and unique deployment
aliases at construction. Alias names are 1–32 ASCII letters/digits/underscores,
starting with a letter. They are deployment/provider aliases, never user/job IDs.
Only these bounded aliases and static reason/category/outcome labels appear in
exposition; actual namespace/tenant/provider identities and mutation tokens do not.
Applications own hosting, request/lock timeouts, scrape credentials, and TLS.

Reuse existing partition-health, bounded eligibility, and global outbox-health
ports. Samples have fixed typed construction-time budgets, not caller-controlled
scrape queries. Expose stored pending/lease/unstarted usage and ceilings,
paused/draining state and coordinator-live observation; sampled eligibility counts,
blockers and readiness age; sampled outbox readiness/claims/exhaustion and age.
Export explicit sample limits, sampled counts, completeness, and separate database
observation timestamps. Different reads are separate snapshots; no cross-scope
atomic snapshot, reconciliation, execution authority, or drain completion is
implied. Incomplete observations remain sampled metrics, never estimated totals.
Absent eligible/outbox oldest age is omitted rather than fabricated as zero.
Future stored outbox creation timestamps clamp oldest age to zero.
Wide integer values may lose precision in Prometheus floating-point storage and
must never be used as repair values. All-or-error scrapes emit no partial metrics
on missing targets, malformed adapter observations, or unavailable repositories.

Add a transport-neutral, synchronous `RecoveryObserver` port to core. Recovery
runner `recover_once_observed` and `run_observed` methods preserve existing entry
points and literal construction. Notify after each returned successful/failed
batch and on cycle timeout; never decide durable scheduling from observations.
Observers must be fast, nonblocking, and nonpanicking. They receive only a fixed
category, success/failure, and observed transition count, without identities or
error payloads. Management `RecoveryMetrics` implements this port with bounded
saturating atomic counters. Applications explicitly share it with their local
recovery runner and metrics router; no production runtime/management dependency
is added. Counters are local process observations, reset on restart, and are not
exact committed totals: failed or timed-out batches can have partial commits that
were not returned. Earlier returned successes remain counted after a later error.

Use fixed metric families with HELP/TYPE metadata, base time units in seconds,
and `_total` suffixes for counters, following the official
[exposition format](https://prometheus.io/docs/instrumenting/exposition_formats/)
and [naming guidance](https://prometheus.io/docs/practices/naming/).
No new crate, production dependency, migration, background sampler, or metrics
SDK is needed for this bounded fixed-family exporter. Shared Utoipa registration
adds a matching metrics profile; generated collection checks support text success
responses alongside existing JSON operations.

<a id="decision-0080-recovery-drills-and-acceptance-checklist"></a>
### Recovery drills and acceptance checklist

- Test cardinality/configuration bounds, label safety, text format, independent
  global authorization before storage, no query overrides, sanitized all-or-error
  scrapes, absent age, partial/complete samples, and constructor/profile isolation.
- Test observer success/failure/timeout behavior and local counter semantics,
  including partial cycles, repeats, saturation, and concurrent increments.
- PostgreSQL drills connect real metrics observations to coordinator takeover,
  stalled unstarted worker recovery, handler-budget exhaustion with uncertain started
  execution, and publisher outage/recovery using stable delivery IDs. Faults are
  injected only in disposable fixtures; assert fencing, unchanged FIFO/credit
  rules, once-only releases, bounded shutdown, and metric/sample meaning.
- Keep schema/collection drift checks and real HTTP scrape assertions. Extend
  operator runbooks with reproducible drill commands, expected observations, and
  limits: local fault injection is not deployment chaos or backup-restore proof.
- Retain contract, implementation with Rust tests, live workflow, and separate
  verified milestone commits on the same branch. Record unrun checks explicitly.

<a id="decision-0080-consequences"></a>
### Consequences

Applications can scrape bounded operational observations and rehearse recovery
without granting scheduling authority or exporting per-user cardinality. Scrapes
can fail when any configured scope is unavailable; Prometheus `up` and
application-owned request timeouts distinguish scrape failure from an observed
zero. OpenTelemetry integration, histograms, dashboards, deployment failure drills,
and a dedicated runnable production management service remain separate work.

<a id="decision-0080-implementation-evidence"></a>
### Implementation evidence

Core exports the object-safe recovery observation port. Runtime observed entry
points preserve existing construction and default behavior while reporting each
returned batch before continuing. Management exports fixed Prometheus families,
bounded immutable target settings, independent global authorization, and local
atomic counters, with no production runtime/PostgreSQL dependency. Shared JSON/
metrics validators retain sample semantics. Rust tests cover public composition,
cardinality and alias safety, metadata/series, authorization, all-or-error failure,
empty ages, partial samples, multiple targets, atomic concurrency/saturation, and
real PostgreSQL fault/recovery scenarios. Read-only scrapes preserve all durable
state. The operator runbook documents interpretation, wiring, and drill commands.

The real Axum/PostgreSQL collection passes 121 requests and 533 assertions,
including the authenticated text scrape and JSON error/refusal paths. The shared
runner retains existing JSON schema checks and validates Prometheus metadata,
unique finite series, fixed aliases, partial outbox completeness, held queue
observations, and local counter meaning. Local collection lint and both generated
artifact drift checks pass.

<a id="decision-0088"></a>
## 0088 — Opt-in runtime tracing

Status: Implemented runtime integration.

<a id="decision-0088-context"></a>
### Context

Milestones 1 and 5 require structured tracing and application observability.
Existing bounded Prometheus diagnostics and recovery counters do not expose
runtime operation spans. Runtime integrations must remain usable without a
particular collector or globally installed subscriber.

<a id="decision-0088-decision"></a>
### Decision

Add a default-disabled `tracing` Cargo feature to the runtime crate. Instrument
worker execution, dispatch steps, partition lanes/pools, outbox and retention
loops, recovery loops and bounded recovery cycles with fixed `wdrr.*` span names.
Use async future instrumentation so spans are entered only while their futures
are polled; never hold an entered-span guard across an await.

Skip all Rust arguments, return values and errors. The only initial dynamic
field is the configured pool lane count. Do not record namespace, tenant,
provider, user, job, worker, owner, lease/delivery token, application reference,
payload, event body, credential or application error-code values. Application
subscribers may add their own deployment context subject to their own policy.

Applications install their subscriber and optional OpenTelemetry bridge/exporter.
The library installs no global subscriber, opens no telemetry connection and
selects no exporter, sampler, retention or backend. Span elapsed lifetime includes
awaits and is not database execution time, provider transport latency, exact
active processing time or liveness. Long-lived runner spans are distinct from
individual dispatch, worker and recovery-cycle spans. Existing metrics retain
their sample-completeness and returned-result semantics.

<a id="decision-0088-acceptance-checklist"></a>
### Acceptance checklist

- [x] Default and feature-enabled runtime builds preserve scheduling APIs and
  behavior, with no telemetry framework dependency in core.
- [x] Async runtime entry points use fixed span names and skip all arguments,
  return values and error bodies.
- [x] Subscriber capture verifies actual runner spans and allowed fields using
  synthetic private-looking application inputs; no storage or publication occurs
  when shutdown was already requested.
- [x] Document subscriber ownership, operation boundaries, measurement limits and
  feature-enabled verification. Run runtime tests in both feature modes.

<a id="decision-0088-consequences"></a>
### Consequences

Tracing becomes an application-composable integration point without changing
PostgreSQL scheduling authority, HTTP contracts or durable state. Runtime
histograms and exporter/dashboard references are implemented separately under
0106; representative overhead and actual deployment acceptance remain external
work in the overall completion checklist.


Decision [0106](#decision-0106) now adds three fixed
skip-all bounded-operation spans: `wdrr.worker.handler`, `wdrr.outbox.dispatch`
and `wdrr.retention.pass`. They instrument their original timeout-bounded futures
and preserve outcome/timing behavior. The optional application-installed metrics
layer counts closed lifetimes for six fixed operations without reading fields;
long-lived run/pool spans are excluded. SDK observations do not imply durable
success, provider timing or liveness. Runnable exporter/dashboard references are
now implemented under that decision; deployment overhead remains separate.

<a id="decision-0103"></a>
## 0103 — Bounded dispatch wake hints

Status: Implemented; package verification recorded in the milestone plan.

<a id="decision-0103-context"></a>
### Context

M3.05 requires a wake hint when no job is claimable. Current runners poll with
configured idle/retry delays. Local wall-clock arithmetic, an incomplete bounded
prefix, or a cache cannot prove that work will remain blocked. Future user heads
also share provider/user start slots and can expire before those slots become due.

<a id="decision-0103-decision"></a>
### Decision

Add an independent `PartitionWakeInspectionRepository` core port addressed by
partition and existing `EligibilityLimit` (1–1000 active queues, plus lookahead).
It returns an optional `PartitionWakeHint`: database observation time, classified
sample count, explicit completeness, and optional next timed opportunity. Missing
partition is distinct from an empty active prefix. This is read-only scheduling
advice, not execution authority, coordinator ownership or a claim candidate.

The PostgreSQL inspection adapter uses the existing indexed bounded active-prefix
statement and shared queue blocker decoder. It takes no row locks and changes no
state. Classify only the requested prefix, never the lookahead. Decode errors in
the prefix refuse the read; malformed lookahead does not broaden observation.
For a complete prefix, consider only pending/retry heads whose blockers are purely
time gates: readiness, provider slot and scoped-user slot. Compute each time as
max(database observation, head readiness, provider slot, user slot), provided it
is strictly before the business deadline. Return the minimum over those heads.
No eligible timed head means no time hint. Incomplete prefixes always return no
time hint. Held, leased, paused, cancelled, expired, capacity-blocked or initial
policy-mismatched heads do not predict their own release. A due time still does
not establish WDRR credit, cursor order, sufficient handler budget or permission.

Add explicit opt-in runner and pool entry points taking a wake-hint source and
validated timeout/minimum-delay/budget settings. Existing entry points retain
configured polling. Consult hints after successful no-active-queue or rate-blocked outcomes, and at
the runner's existing configured pause after its maximum consecutive `Continue`
results. Earlier continuations still resume promptly without hint reads. A scan
budget result never establishes idle or completeness. At that existing bounded
yield a hint can only shorten the same configured pause, never lengthen it. Claims,
authority/capacity errors and failed dispatch do not consult hints. Hint reads are
outside the local dispatch mutex and all writer transactions. They cannot create
a claim backlog or execute handlers.

Keep the originally scheduled polling deadline as an upper bound, including
hint-read time. Time out the hint read within the smaller of its configured
budget and remaining polling interval. Missing/error/timeout/incomplete/malformed
results retain that deadline. Convert a valid database duration (hint minus its
observation) to a local monotonic timer, never compare database and local wall
clocks. Apply an explicit positive minimum delay to avoid a due-hint busy loop,
without extending the original polling deadline. Observe shutdown during reads
and sleeps. Every subsequent attempt repeats the existing fenced acquisition,
preparation, claim and start checks. Stale/early hints only cause extra checks;
late hints never postpone the normal polling deadline.

This introduces no default sleep/scan values, notifications, Redis connection,
HTTP authority or cached scheduling decisions. Redis projections/rebuild remain
a separate required package. An application clock interface cannot replace
PostgreSQL time for durable decisions; this package needs only database-relative
durations and monotonic local waits.

<a id="decision-0103-acceptance-checklist"></a>
### Acceptance checklist

- [x] Public object-safe hint port and external-consumer contract checks.
- [x] PostgreSQL bounded single-snapshot read, blockers/rates/deadline/sample
  semantics, lookahead, missing/empty and read-only preservation tests.
- [x] Runner hint timing, original polling cap, floor, timeout/error/malformed
  fallback, shutdown and continuation regressions.
- [x] Pool integration preserves dispatch serialization and worker concurrency.
- [x] Operations guidance, workspace checks and milestone evidence.

<a id="decision-0103-consequences"></a>
### Consequences

Hints can reduce time to the next authoritative check without suppressing polling
or changing strict WDRR. They add one bounded read only when explicitly enabled.
Finite functional fixtures do not select deployment budgets or establish latency
SLOs. Load execution remains deferred under [0094](delivery.md#decision-0094).

Related: [eligibility diagnostics](operations.md#decision-0079),
[runner](#decision-0046),
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0103-current-implementation-evidence"></a>
### Current implementation evidence

Core exposes the object-safe bounded hint port with an external-consumer check.
PostgreSQL inspection reuses the eligibility statement and shared blocker decoder.
Its fixtures cover pending/retry readiness, all shared scopes, explicit policy
versions versus initial mismatches, max time gates then minimum head opportunity,
deadline equality, held/paused/capacity/cancelled/expired/leased inputs, draining,
corrupt lookahead versus prefix, missing/empty and read-only observations while
writer rows are locked. Full stored snapshots remain unchanged by reads. Fixture
lease/corruption edits are diagnostic inputs, not execution or mutation APIs.
The runner now exposes an explicit hint entry point. Seven paused-clock unit
cases cover relative timing, floor/read time, original deadline, fallback,
timeout, shutdown/closed channels and false stop updates. Public runner tests
exercise eligible versus authority/capacity/error paths, earlier prompt scans,
configured continuation yields, legacy polling and pre-dispatch validation. A
real PostgreSQL future retry FIFO completes through the hint-enabled runner.
The pool now exposes the same opt-in source/settings, validates every lane before
starting any work, and retains the existing supervisor/drain behavior. A stalled
hint read does not retain the dispatch mutex: a sibling dispatch proceeds at the
same monotonic instant. Real PostgreSQL cases retain FIFO/capacity/worker waves
and completion-error sibling drain through both old and hint-enabled entry points.
Legacy entry points retain polling.

<a id="decision-0103-continuation-yield-refinement"></a>
### Continuation-yield refinement

The first real runner integration fixture showed that a future retry-only FIFO
returns bounded `Continue` visits rather than `NoActiveQueue`. Restricting reads
to the latter would leave that required future-head advice unused. Allow a hint
only at the runner's already configured consecutive-continuation pause. This
preserves prompt earlier scans, the original pause deadline, strict cursor order
and PostgreSQL authority; it changes no fairness or eligibility guarantee.

The [operations procedure](../operations/recover-workers.md#optional-bounded-wake-advice)
and compiled public example cover source/settings wiring, pool-wide validation,
query budgets, deadline/floor semantics, fallback, shutdown and preserved durable
authority. This completes 0103, not Redis projection/rebuild, remaining main
implementation or deferred deployment/load acceptance.

<a id="decision-0104"></a>
## 0104 — Recoverable non-authoritative cache projections

Status: Implemented; deployment sizing and load acceptance remain separate.

<a id="decision-0104-context"></a>
### Context

M0.08 and M5.07 require recoverable cache projections, not merely a statement that
Redis is optional. PostgreSQL already exposes bounded policy, health, queue-page
and wake reads. Redis dependencies must not become mandatory for core, durable
writers or runtimes. Cached observations can become stale and must never become
a second queue, WDRR ring, lease store or source of rate/capacity authority.

<a id="decision-0104-decision-and-dependency-boundary"></a>
### Decision and dependency boundary

Add an optional `wdrr-scheduler-cache` workspace member depending inward on core.
Default features provide bounded L1 caching; an explicit `redis` feature adds
L2. Neither core, PostgreSQL, runtime nor management depends on this member.
Applications compose its repository-backed source from existing inspection ports.
No source files move. This boundary isolates client/serialization dependencies,
cache resource budgets and loss/rebuild tests from durable scheduling.

Support seven exact projection keys: provider rate, scoped-user rate, provider
concurrency, unstarted capacity, partition health, bounded active-queue page and
bounded partition wake advice. Page cursors/limits and wake budgets participate
in identity; shared user keys retain provider/tenant/namespace scope. Configuration
covers the four already versioned policy controls. Initial application/provisioned
scheduling constants remain PostgreSQL-validated and are not inferred from cache.

Keep typed projection values and a separate provisional candidate-hint view of
active-queue pages. Candidate hints contain locally ready, unheld pending/retry
head identity and ring position at the page observation. They do not check shared
rates, credit, handler budget or a coordinator fence, and are not `PreparedHead`.
They cannot reorder or replace the strict persisted traversal. Queue summaries
may expose stored diagnostic credit/counts; they cannot own or mutate that state.
Read families have independent observations, never a cross-read atomic snapshot.

<a id="decision-0104-bounds-clocks-and-freshness"></a>
### Bounds, clocks and freshness

L1 has explicit positive entry capacity and TTL. Serialized entries have an
explicit byte bound under a structural 1 MiB ceiling. Read/source/write timeouts
and rebuild batch limits are explicit; no deployment defaults. Validate bounded
vectors and exact key/family before cloning/encoding. A clock interface supplies
local monotonic elapsed time for memory expiry and deterministic tests; durable
readiness, slots and leases continue to use PostgreSQL time. Backward local clock
observations invalidate memory entries. An application clock never authorizes work.

Results expose PostgreSQL/L1/L2 provenance and remaining cache residency where
applicable. TTL bounds cache residency, not current-state correctness or a global
replication-lag SLO. Actual source observation times and durable policy versions
remain visible. For versioned policy keys, a caller can require a positive minimum
version: older cache entries are misses, and an older authoritative-source result
is refused rather than presented as satisfying that floor. Matching versions do
not prove that live counters or unrelated fields are current. Cache publication
can race; no linearizable or monotonically current management view is promised.

Do not silently install cached repositories behind existing HTTP inspection
constructors. Applications authorize the exact scope before cache access and
explicitly present stale-observation semantics in their own views. Only an
explicit wake-source wrapper may implement the existing advisory wake port:
0103 still bounds all waits by normal PostgreSQL polling and revalidates every
claim/start. Redis advice never suppresses the authoritative walk.

<a id="decision-0104-storage-fallback-and-rebuild"></a>
### Storage, fallback and rebuild

Use a versioned bounded wire envelope with exact-key identity and typed decoding.
Canonical length-preserving key encoding and a deployment-specific namespace
separate databases/scopes/pages. Hash cache keys so raw user/job identities are
not printed in Redis key names. This is not encryption or authorization; cached
observations remain protected application data. Store no payload bodies,
credentials, mutation tokens, audit actors or outbox bodies. Failures are sanitized.

L2 uses atomic value/expiry operations and positive expiry. Missing, expired,
wrong-key/family/version, malformed, oversized or unavailable cache entries fall
back to the configured PostgreSQL-backed source. A cache outage/write failure
cannot turn a successful source read into a scheduling/storage failure. Source
errors are never fabricated as successful or empty data. Do not negative-cache
absent keys. Memory/backend cleanup affects only this adapter's exact entries;
never use Redis `KEYS`, unbounded `SCAN`, `FLUSHDB` or scheduler-state deletion.

Explicit refresh/rebuild processes at most an application-supplied bounded list
of exact keys, bypasses cache reads, and reloads source values sequentially. It
preserves earlier cache-only refreshes if a later source fails and reports bounded
progress. No durable writer/outbox transition is required to use or rebuild the
cache. After loss, ordinary misses or explicit refresh reconstruct entries from
PostgreSQL; operator Redis-key maintenance is not a recovery dependency.

<a id="decision-0104-version-one-identity-and-encoding"></a>
### Version-one identity and encoding

A storage key is `wdrr-cache:v1:<SHA-256 deployment namespace>:<SHA-256 key>`.
The exact key is a canonical JSON array containing a version/family tag and
ordered typed identity components, including shared-user scope and read bounds.
Arrays avoid map-order feature differences and preserve opaque UTF-8 component
boundaries. The deployment namespace is explicit, nonempty, NUL-free and at most
255 bytes. Hashing uses the existing repository SHA-256 dependency; no credentials
or raw identifiers appear in the storage key.

The version-one envelope contains required `schema`, `identity` and `value`
fields, with closed typed family data. Reject unknown/duplicate fields and unknown
families/versions. Wide integer fields use canonical decimal strings; source
`SystemTime` values use signed decimal nanoseconds from Unix epoch, preserving
pre-epoch and sub-microsecond observations. Rate intervals retain normalized
microsecond strings. Entry limits are explicit positive bytes up to 1 MiB, applied
before decoding and during bounded serialization. Optional-crate serialization
helpers leave core without serialization derives/dependencies.

<a id="decision-0104-acceptance-checklist"></a>
### Acceptance checklist

- [x] Optional member, exact typed keys/values/source and public consumer checks.
- [x] Monotonic clock, validated bounds, L1 expiry/eviction/provenance/version-floor
  behavior, source/error handling and bounded refresh tests.
- [x] Versioned bounded codec and exact namespace/key/family validation.
- [x] Opt-in Redis adapter with real expiry/loss/corruption/outage/rebuild tests.
- [x] Advisory wake integration retains 0103 polling/fencing under cache loss.
- [x] PostgreSQL composition, operations/upgrade guidance, CI/default/all-feature
  checks, dependency-boundary audit and milestone evidence.

<a id="decision-0104-consequences"></a>
### Consequences

The cache can reduce read traffic while all accepted work and scheduling state
remain recoverable in PostgreSQL. Cache loss can increase reads or latency but
cannot lose work or grant execution authority. This does not implement reporting
history export, observability histograms, deployment acceptance or the rest of
the main inventory. Dedicated load execution remains deferred under
[0094](delivery.md#decision-0094).

Related: [baseline cache responsibilities](../0001-architecture-decisions.md#3-postgresql-and-redis-responsibilities),
[workspace boundary](delivery.md#decision-0023),
[wake advice](#decision-0103),
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0104-current-implementation-evidence"></a>
### Current implementation evidence

The initial source foundation depended only on core. Public consumer tests exercise
all seven families, all user-rate scopes, exact page/wake budgets, missing/errors,
bounded candidate selection and malformed scope/family/page/version data. Source
composition invokes only existing read ports and preserves their errors/absence.
Policy versions remain visible, while non-policy values expose no single policy
version. Candidate derivation preserves the original page and excludes held,
leased, future and expired heads. Physical caching was pending at that foundation
boundary; L1 and opt-in Redis evidence now follow below.

Exact hashed projection identities are now implemented and tested against an
independently computed digest vector, deployment/family/scope/cursor/budget
separation, opaque UTF-8 boundaries and sanitized invalid-namespace errors. Value
encoding, L1 and opt-in Redis storage are now implemented.

The codec now round-trips all seven typed families through closed remote field
definitions inside the optional member. It preserves signed nanosecond timestamps,
nullable metadata and wide decimal policy/count fields, rejects unknown/duplicate
fields, and revalidates exact family/scope/page/health/wake invariants on decode.
Bounds apply before parsing and through a bounded writer, including exact-size
boundary tests. Public codec examples compile. Eighteen consumer checks cover
codec, identity and source behavior at that boundary. L1 evidence follows below.
The implementation uses [Serde remote derives](https://serde.rs/remote-derive.html)
and the repository-pinned [SHA-256 API](https://docs.rs/sha2/0.10.9/sha2/), without
adding serialization dependencies to core.


The clock/settings contract (`1318b02`) and L1 implementation (`bca4519`) now add
source/memory provenance, positive remaining residency, exact expiry, bounded LRU,
known policy-version floors and sequential bounded refresh. Fourteen L1 consumer
checks cover hits/misses, source errors/missing/invalid data, oversized uncached
success, source timeout/cancellation, clock rollback/clear during in-flight reads,
expiry arithmetic overflow and partial refresh. Three explicit settings/request
checks and an external core clock test also passed. At the L1 checkpoint, the cache suite contained
35 consumer checks and two compiled examples. Workspace all-target/all-feature
check and Clippy passed; the core normal dependency tree remains empty. Tokio
source-read timers are isolated in the optional member. No PostgreSQL, Redis or
load execution is claimed for L1-only validation. Redis integration evidence is
recorded below; final PostgreSQL/advisory integration evidence follows it.


<a id="decision-0104-redis-integration-contract"></a>
### Redis integration contract

The opt-in `redis` feature supplies `RedisProjectionStore`, accepting an
application-configured redis-rs client and explicit TTL/read/write budgets. No
credentials or connection URLs enter errors or diagnostics. TLS features are
selected by the application. The adapter targets one application-configured
Redis endpoint; no automatic cluster/Sentinel discovery is implied.

Read one exact hashed identity through a fixed bounded Lua script: inspect PTTL
and STRLEN, refuse missing/nonexpiring/nonpositive/over-budget entries, and return
GET plus TTL atomically only for a bounded body. This avoids transferring an
oversized stored string merely to reject it locally. Read timing subtracts the
whole local operation and a millisecond precision guard from returned residency.
The script contains no loops or enumeration. The controller still validates the
closed envelope, family, exact identity, scope and optional policy version floor.
This bound assumes the configured Redis endpoint executes the fixed script; it
is not a generic hostile RESP-server parser limit.

Writes use one SET with positive PX expiry, flooring the explicit TTL to whole
milliseconds without extending it. Sub-millisecond TTL settings are refused for
Redis. Delete affects only one exact adapter identity. Operations have cooperative
budgets including connection acquisition/creation. Reuse one lazily connected,
serialized multiplexed connection; errors/timeouts discard its local handle for
a later fresh connection, with no application reconnect loop or unbounded request
queue in this adapter. Redis-rs owns its internal connection driver.

An explicitly composed L1/L2 controller reads memory, then Redis, then source.
Redis hits expose Redis provenance and promote into L1 for at most the smaller
of remaining Redis residency and configured L1 TTL, including promotion time.
Cache faults/invalid values are misses; source errors remain errors. Source fills
may publish both layers without making cache-write success a source-read condition.
Clear invalidates only L1; explicit exact-key Redis deletion is separate. Refresh
bypasses both read layers, reports stored if at least one layer accepted a valid
source value, and removes exact entries for a missing source row. Publication may
race and creates no monotonic management view. Existing HTTP/runtime entry points
remain unchanged until an application explicitly composes the advisory wrapper.

Implementation follows [redis-rs async connection configuration](https://redis.io/docs/latest/develop/clients/rust/connect/),
[Redis EVAL](https://redis.io/docs/latest/commands/eval/),
[PTTL](https://redis.io/docs/latest/commands/pttl/) and
[SET PX](https://redis.io/docs/latest/commands/set/). Real fixture tests must prove
exact expiry, nonexpiring/oversized/corrupt/wrong-identity refusal, exact-key loss,
outage fallback and bounded source rebuild before final cache acceptance.


<a id="decision-0104-redis-implementation-evidence"></a>
### Redis implementation evidence

Contract `f1b5b82`, storage adapter `8ebad26` and L1/L2 composition `6a9ca8e`
implement the opt-in exact-key layer. Operating guidance, the cache runbook and
independent CI feature gates are in `21b0136`. The feature is default-disabled;
normal default cache dependencies exclude Redis and core retains no normal
dependencies. No existing crate acquires a cache dependency.

The exact CI nextest command ran locally with two test threads: 44 checks passed,
none skipped, including seven disposable Redis 7.4 fixtures. Nine Redis-specific
checks cover settings/precision, silent endpoint timeout/no automatic retry,
bounded exact storage and deletion, persistent/oversized/wrong-type/expired/
wrong-identity/corrupt data, operation outage/reconnect, both L1 promotion bounds,
version floors, source errors, exact loss, missing-row eviction, bounded rebuild,
partial refresh and Redis-only publication when L1 cannot store. Successful source
values remain successful during cache failure and oversized values remain
uncached. Three compiled examples, workspace all-target/all-feature check and
Clippy, default library compile, format and workflow YAML parsing passed. Hosted
CI execution is not claimed.

The initial Redis rebuild fixtures used an explicit synthetic source. Final
PostgreSQL-backed source/recovery and advisory wake evidence now follows below.
The broader main implementation remains open; load stays deferred under 0094.


<a id="decision-0104-cached-advisory-wake-composition"></a>
### Cached advisory wake composition

`CachedPartitionWakeRepository` is an explicit wrapper around an application-owned
`Arc<MemoryProjectionCache>`. Its observation method returns full cache provenance;
its implementation of the existing advisory `PartitionWakeInspectionRepository`
returns only the original typed wake snapshot. This intentional advisory-only
projection does not implement authoritative ring, claim or start ports and is
never installed by existing constructors. Applications opt in by supplying the
wrapper to 0103 `PartitionWakeHints` and `run_with_wake_hints`.

Preserve the original database observation/opportunity timestamps without
advancing them with a process wall clock. Cached advice may be stale or miss a
new gate/opportunity; 0103's original polling deadline, bounded read time, minimum
yield and current PostgreSQL revalidation remain mandatory. Incomplete/no-time
advice retains polling. Source absence stays absent, source inspection errors
retain their typed meaning and source timeout maps to sanitized Unavailable.
No cache absence or failure becomes execution authority or a fabricated hint.

Functional acceptance must compose the public wrapper with runner/pool timing,
shutdown and stale/error cases, then compose real PostgreSQL sources with L1/Redis
loss, stale policy/queue observations, exact version floors, bounded refresh and
fenced claim/start. These integration tests may depend on PostgreSQL/runtime as
dev-dependencies of the optional cache member. No production reverse cache edge
or implicit HTTP cache is permitted; default/Redis compile gates must still prove
the production dependency boundary. Dedicated load execution remains deferred.


<a id="decision-0104-final-integration-evidence"></a>
### Final integration evidence

The advisory contract (`84bd9f8`) and wrapper (`4655560`) preserve original
database timestamps, exact partition/budget identity, incomplete/missing/error
semantics and full-provenance observations. Real PostgreSQL/Redis checks
(`a5fc25c`) compose all seven source families, preserve durable JSON state across
cache reads/loss/rebuild, enforce known policy floors and retain source errors
when both Redis and PostgreSQL are unavailable. Real held queues, non-head jobs,
wrong coordinator fences and held attempt starts are refused despite stale ready
advice. Correctly released/current FIFO work can claim and start only through the
normal PostgreSQL ports; a repeat start returns AlreadyStarted.

Continuous runtime composition (`c597fd0`) checks sequential and pooled runners
with far-future L1/Redis advice and Redis loss. Both return to authoritative polling
and shut down without leasing or starting the future head. The fixture's broad
5-second guard is a functional deadlock check, not a latency/SLO measurement.
Operations/conventions are updated in `1c326c4`; test-only PostgreSQL/runtime/SQLx
edges do not enter production dependencies.

The exact CI cache command passed locally: 50 checks across ten binaries, none
skipped, two test threads, including ten Docker-backed Redis or compound
PostgreSQL/Redis fixtures. Workspace all-target/all-feature check and Clippy,
seven workspace doctests (four cache examples), independent default cache compile,
production dependency/feature audit, format, changed Markdown links and workflow
YAML parsing passed. Hosted CI and final whole-project validation remain separate.
M0.08/M5.07 cache implementation is now present, and 0105's core clock boundary is
consumed by real L1 expiry. No dedicated load fixture ran, and no workload/SLO,
production performance or deployment acceptance is inferred from these checks.

<a id="decision-0105"></a>
## 0105 — Monotonic application clock boundary

Status: Implemented for local cache residency.

<a id="decision-0105-context"></a>
### Context

M1.08 still names a clock interface, while durable correctness explicitly uses
PostgreSQL time. The recoverable cache now needs deterministic local expiry and
clock-regression tests. An unused wall-clock trait, or injecting a process clock
into SQL scheduling, would not resolve that requirement safely.

<a id="decision-0105-decision"></a>
### Decision

Expose a transport-neutral core `MonotonicClock` port returning elapsed
`std::time::Duration` from an instance-local arbitrary origin. Implementations are
thread-safe, nonblocking and nonpanicking. The origin must remain stable for the
clock instance, and production readings must not decrease. Elapsed values are not
Unix timestamps and cannot be compared across instances, serialized as durable
authority or substituted for PostgreSQL clocks.

The optional cache member supplies `SystemMonotonicClock` backed by a private
`std::time::Instant` origin. Applications supply it explicitly or provide a test
clock. L1 expiry/remaining residency use that same instance. If a reading moves
backward, invalidate memory entries and reject fills begun in an earlier clock
generation; a later successful source read may repopulate the cache. Exhausting
an invalidation generation conservatively disables memory publication. No cache
failure changes durable scheduling or fabricates a source result.

Source-read timeouts remain cooperative async runtime budgets, independent of
the injected expiry clock. Cache capacity/TTL/timeouts and refresh batch budgets
are explicit positive validated values, not deployment defaults. Minimum policy
versions apply only to versioned policy keys and cannot certify live counters.
Cache reads always expose source/memory/Redis provenance; existing authenticated
HTTP constructors do not silently acquire cached reads.

No PostgreSQL writer or authoritative selection port accepts this clock. All
claim/start/fence/token, deadline, rate and recovery checks retain server time.
This interface satisfies the planned generic clock boundary through an actual
non-authoritative consumer without weakening the durable-time invariant.

<a id="decision-0105-acceptance-checklist"></a>
### Acceptance checklist

- [x] Public object-safe core clock contract and external-consumer test.
- [x] Standard cache clock, explicit bounds and request/version-floor contracts.
- [x] L1 expiry, remaining residency, rollback/in-flight-fill and source timeout
  tests demonstrate the boundary in use.
- [x] Dependency/authority audit, operations and milestone evidence.

Related: [cache projections](#decision-0104),
[correctness guide](../../.github/agent-guides/correctness.md),
[active design](../0002-wdrr-scheduler-design.md).


<a id="decision-0105-verification-evidence"></a>
### Verification evidence

Contract `1318b02` exposes the object-safe dependency-free port and validates
explicit settings and policy requests. Implementation `bca4519` uses the supplied
clock for L1 residency, with fourteen external behavior checks including backward
readings, old in-flight fills, exact expiry, explicit clear, timeout/cancellation
and overflow. Operating guidance is recorded in `782f8b1`. The source timeout uses
Tokio time independently of injected readings. Core has no normal dependencies;
no PostgreSQL writer accepts the port. Workspace all-target/all-feature checks and
Clippy, 35 cache consumer checks, the core clock test and both compiled cache
examples passed. This resolves M1.08's clock interface through a real consumer;
it does not complete Redis/cache acceptance or deferred deployment/load gates.

<a id="decision-0106"></a>
## 0106 — Application-owned runtime telemetry and dashboards

Status: Implemented reference integration; application deployment/overhead acceptance remains separate.

<a id="decision-0106-context"></a>
### Context

M5.05 still requires OpenTelemetry integration, useful histograms and dashboard
artifacts. Existing authenticated bounded management scrapes describe database
observations and process-local returned recovery results. Optional tracing (0088)
exposes async operation spans but does not supply a metrics layer or exporter
example. Neither must become scheduling authority or install a backend globally.

<a id="decision-0106-decision"></a>
### Decision

Add a default-disabled runtime `telemetry` feature building on `tracing`, the
OpenTelemetry metrics API and tracing-subscriber. No telemetry framework enters
core, PostgreSQL or management. Applications supply their own Meter and install
`RuntimeMetricsLayer` in their own subscriber. No library global, SDK provider,
exporter, collector connection, sampler or flush/shutdown policy is installed.
SDK/exporter helpers stay example/test-only.

Record one histogram, `wdrr.runtime.span.duration`, with seconds as its unit and
one attribute `operation`. Its six fixed values describe partition dispatch,
worker execution, handler future, recovery cycle, outbox dispatch and retention
pass. Match exact runtime span names and targets, ignore all fields/events and
other spans. Add three fixed-name, skip-all spans for handler, outbox dispatch and
retention pass; retain all existing tracing/privacy behavior. No job/user/tenant/
provider/token/body/error-code label is added. Applications own fixed deployment
resource attributes and collector access, and must not add unbounded identities.

Elapsed span lifetime includes awaits and local scheduling until close. Histogram
count means locally closed spans, including errors, timeouts and dropped futures;
it is not success count, durable transition count, exact call count, provider
transport latency, exclusive CPU time or proof of liveness. A filtered/missing
subscriber, sampling/filtering, dropped telemetry, delayed span references or a
process crash can change coverage/timing. Nested worker/handler timings overlap
and must not be summed. Long-lived run/pool spans are not histogrammed.

Require explicit histogram bucket boundaries: 1–32 finite positive strictly
increasing seconds. No deployment buckets or SLOs are defaulted. Applications own
SDK aggregation/export temporality, resource cardinality, collection cadence,
transport timeouts/TLS/credentials, shutdown and backend-specific conversion.
Instrumentation is local and non-authoritative; it must not hold entered guards
across await or change durable timing, outcome classification or retry policy.

Supply runnable application examples for stdout and optional OTLP exporter/trace
composition without installing library globals, plus a collector/Prometheus and
Grafana reference workflow. Use synthetic resources and explicit example-only
budgets. Dashboard queries must preserve process-local versus repeated database
observation semantics and sample completeness, and must not invent production
alert thresholds or claim production acceptance.

<a id="decision-0106-acceptance-checklist"></a>
### Acceptance checklist

- [x] Optional metrics layer, explicit validated buckets, exact fixed operations
  and bounded privacy-preserving SDK observations.
- [x] Three async operation spans retain feature-disabled behavior, timeout/drop
  semantics and existing scheduling paths.
- [x] Public runtime/SDK tests cover actual operation spans, errors/cancellation,
  boundaries, unrelated spans/fields, non-overlapping subscriber contexts and
  deterministic histogram counts/buckets without a global installation.
- [x] Runnable stdout/OTLP application examples and collector/dashboard artifacts
  with validation, explicit ownership and no invented deployment SLOs.
- [x] Default/all-feature dependency, CI, docs/operations and milestone evidence.

<a id="decision-0106-consequences"></a>
### Consequences

Applications can observe local runtime elapsed distributions and combine them
with existing authenticated bounded management metrics. Neither view establishes
execution authority, exact durable totals or completed recovery. Representative
export overhead, workload-derived buckets/alerts and production deployment
acceptance remain external and deferred load gates under 0094. Reporting/history
and other main requirements remain separate.

Implementation follows the primary [OpenTelemetry metrics API](https://docs.rs/opentelemetry/0.33.1/opentelemetry/metrics/index.html)
and [tracing subscriber Layer contract](https://docs.rs/tracing-subscriber/0.3.23/tracing_subscriber/layer/trait.Layer.html).
Related: [0080](#decision-0080),
[0088](#decision-0088), [active design](../0002-wdrr-scheduler-design.md),
[main inventory](../implementation-status.md).


<a id="decision-0106-current-library-evidence"></a>
### Current library evidence

Contract `64d589a`, metrics layer `ec25a51`, bounded operation spans `3bb2bf5` and
operating/CI guidance `d2d909c` implement the library slice. Eight SDK consumer
checks verify exact bucket/count/attribute behavior, privacy from fields/events,
all six actual runtime operations, error/drop/timeout observations, independent
scoped subscribers and safe duplicate installation. Default runtime compilation
excludes telemetry frameworks; SDK is dev-only and core remains dependency-free.

Ordinary nextest runs passed 28 checks without features and 37 with telemetry,
including existing tracing privacy capture. Both ordinary selections skipped 50
ignored database/load tests. Two deterministic load-profile input/order unit
checks are included in those ordinary totals; no load workload or dedicated
ignored dispatch/retention trial ran. A separate bounded selection passed three
real PostgreSQL regressions with telemetry enabled: worker success/outbox commit,
handler-budget exhaustion preserving a started lease, and stalled-publication
shutdown leaving the claim unacknowledged. This is not a full ignored-suite run.

Workspace all-target/all-feature check and Clippy, three runtime doctests,
formatting, production dependency audit, workflow YAML and changed Markdown links
passed. Hosted CI is not claimed. The exporter/dashboard artifacts were pending at
that library checkpoint; their final implementation evidence follows below. The
broader main goal and deferred load/deployment acceptance remain open.


<a id="decision-0106-exporter-and-dashboard-completion-evidence"></a>
### Exporter and dashboard completion evidence

The runnable application (`c0b629c`) owns stdout or OTLP/HTTP metrics and traces,
explicit synthetic resources/buckets, transport timeout/retry/queue settings,
scoped subscriber and full flush/shutdown attempts. Exporter/TLS/SDK/bridge
packages remain dev-only; independent default runtime compile and metadata audit
confirm no production dependency drift and core remains dependency-free.

The pinned Collector/Prometheus/Grafana reference and validator (`8e601d0`) provide
two provisioned dashboards and nineteen PromQL targets. The exact CI command,
`python3 scripts/check-telemetry.py --docker`, passed locally. It verified three
actual dispatch traces and cumulative histogram count 3 on stdout, sanitized
unavailable-exporter failure, Collector configuration, Prometheus configuration/
exposition, real OTLP count/buckets/resource labels, three Collector debug traces,
both Grafana dashboards, every query and Grafana's live Prometheus datasource.
The default scrape preserves resource job/instance as exported_job/exported_instance;
validation checks their values. Numeric buckets account for Prometheus canonical
float spelling. The initial Grafana migration uses a bounded 120-second readiness
guard, not an application startup target. The unique project's containers/data
were removed after validation.

The management reference deliberately has no application target; its valid empty
queries do not establish populated management panels, application authentication,
production deployment or observation completeness. Applications configure their
own authorized scrape. Dashboard semantics preserve per-exporter durable gauges,
sample completeness and reset-aware local counters without alert/SLO thresholds.

Operating/CI guidance (`16db712`) adds an independent reference validation job.
Eight SDK checks, existing tracing privacy capture, workspace all-target/all-feature
check and Clippy, eight workspace doctests, formatting, static reference checks,
workflow parsing, dependency audit and documentation links passed locally. No
hosted workflow run, dedicated load workload, representative exporter overhead,
production alert selection or deployment acceptance is claimed. M5.05's reusable
implementation/reference deliverables are now present. Reporting/history,
hosting/control-scope reconciliation, final whole-project functional checks and
external gates remain in the main inventory.

<a id="decision-0107"></a>
## 0107 — Durable audit reporting delivery

Status: Implemented reference integration; application deployment/load acceptance remains separate.

<a id="decision-0107-context"></a>
### Context

M5.06 requires sending detailed audit/history to a reporting store or read replica.
The scheduler retains audit metadata indefinitely, but has no export receipt or
reporting sink. Advancing a read cursor by the greatest visible identity can skip
an earlier identity committed by a longer transaction. Periodically repeating all
retained history would avoid that loss but makes ongoing work grow with history.
We choose a separate delivery ledger and an application-owned reporting store.

<a id="decision-0107-decision-and-authority"></a>
### Decision and authority

Add transport-neutral core reporting identities, record/body bounds and delivery
ports; PostgreSQL owns capture, bounded historical backfill, claim generations
and acknowledgements. Runtime invokes an application `AuditSink` outside database
transactions and provides an explicit stoppable runner. No library selects a
reporting backend or installs a network client. Applications authorize this
whole-database audit export, credentials, hosting and protected sink access.
Existing partition/job/outbox/metrics permissions imply no reporting access. No
HTTP routes are added by this package; any later HTTP surface requires its own
independent contract and authorization.

Reporting conveys recorded audit history, not a complete provider-execution trace
or a new domain outbox. Audit coverage remains what the current durable writers
record; no missing admission/start event is invented. Job/outbox metadata remain
available through their existing reads. No payload bodies, provider credentials,
lease mutation tokens or outbox bodies are copied. Actor/reason and scoped audit
identities are protected reporting data, not log/metric labels. Reporting never
authorizes jobs, changes FIFO/credit/rates/capacity/leases, or prunes source history.

<a id="decision-0107-atomic-capture-and-existing-history"></a>
### Atomic capture and existing history

A forward migration adds a compact `scheduler_audit_reporting_deliveries` ledger
referencing retained audit IDs and a singleton reporting state row. An AFTER INSERT
trigger inserts one delivery intent in the same transaction as each new audit.
A failure rolls back the audit and its surrounding transition; it is never silently
ignored. Capture is unconditional after upgrade, even without an active reporter.
This intentional metadata write/storage cost avoids enablement races and is not
claimed to have zero overhead. Old audit writers remain SQL-compatible but their
database role must receive the new trigger-required ledger privileges before
upgraded writers resume. Use invoker privileges; no SECURITY DEFINER privilege escalation.

The migration takes a writer-conflicting audit-table lock before installing
capture and freezing the greatest committed old audit ID. It stores that frozen
upper bound and a zero initial historical cursor; it does not insert all historical
ledger rows in the migration. Existing writer transactions with audit inserts must
commit/abort before this boundary. Later inserts always run capture, regardless
of their identity allocation/commit order. A bounded backfill visits at most an
explicit 1–1000 rows plus one lookahead through the frozen old prefix, inserts
missing intents idempotently and advances its checkpoint atomically. It never
uses an advancing visible-ID cursor as the live delivery feed.

The migration preserves old records and scheduling data. New optional source/
destination audit columns describe configuration. Their new-row constraint may
be NOT VALID for old rows, whose newly added fields are necessarily NULL, avoiding
an unbounded validation scan during upgrade. New inserts/updates are still checked.
Applications own migration quiescence/lock/statement budgets; the audit writer
barrier is not a claim of an online zero-pause upgrade. SQL replay must preserve
the frozen bound, existing checkpoints, intents, leases and acknowledgements.

<a id="decision-0107-configuration-and-delivery"></a>
### Configuration and delivery

Bind one logical `AuditSourceId` and `AuditDestinationId` through a create-only,
authenticated-actor/reason command. Matching repeats are no-ops; conflicting values
are refused, and a real configuration creates one global audit/capture record.
These are bounded opaque logical names, not backend URLs or credential proof.
All backfill/claim/ack calls require the configured pair; unset or mismatched
identities fail. One ledger represents one logical destination. Applications may
fan out behind a durable idempotent sink; multiple independent subscriptions,
retarget/reset and receipt pruning are not silently provided.

Claim one unpublished, unleased/expired delivery under normal database-time and
row-lock fencing. Use a positive whole-microsecond lease no longer than the
existing structural 24-hour outbox ceiling. Increment a positive BIGINT generation
without wrap. Concurrent exporters use SKIP LOCKED; no claim result proves the
backlog drained (live claims or exhausted generations can remain). Read the
immutable audit body with a caller-chosen positive serialized bound up to 1 MiB;
refuse oversized/inconsistent data rather than skipping or acknowledging it.
Return the audit ID, generation and lease metadata, never a job execution token.

The application sink receives stable `(source identity, audit ID)` plus a versioned
record. It must idempotently compare repeated immutable content and refuse a
conflicting body under that key, not silently replace it. Sink acceptance must
mean durable reporting acceptance according to the application's sink contract.
A source/destination name is not sink authentication. Restore/fork/identity reuse
can conflict with previously exported data; applications own coordinated source/
destination restore and reconciliation, and must not reset receipts or retarget
by guessing. Conflict is a surfaced refusal, not proof of corrected history.

After sink acceptance, acknowledge only the current generation while its lease
is live. Same-generation committed acknowledgement may repeat without another
write; stale receipts never acknowledge a new claim. Sink failure, timeout,
cancellation, response loss or late acknowledgement can cause replay. Do not retry
the sink inside database transaction retries or claim exactly-once delivery.
Optional known-abort database retry must retain its original command/receipt and
preserve existing SQLSTATE rules; legacy constructors remain single-attempt.

<a id="decision-0107-version-one-record-and-runtime-bounds"></a>
### Version-one record and runtime bounds

The PostgreSQL adapter emits an explicit approved version-one JSON schema for
current audit columns, including action/actor/reason, exact global/partition/shared
user scope, job/user correlation and recorded before/after policy/repair/retention
values. No automatic `to_jsonb(entire_row)` exposure of future columns. Wide
integers are canonical decimal strings and timestamps preserve PostgreSQL
microseconds in a canonical UTC representation. JSON generation and byte checks
stay outside dependency-free core. Core carries bounded versioned UTF-8 bytes;
source adapters own schema correctness and sinks own version support.

The version-one allowlist is explicit in the adapter's
[`record_v1.sql`](../../crates/wdrr-scheduler-postgres/src/audit_reporting/sql/record_v1.sql).
It emits a flat object containing numeric `schema_version: 1`, each current audit
column by its stored name, decimal-string BIGINTs, nullable strings and UTC
`YYYY-MM-DDTHH:MM:SS.ffffffZ` timestamps. Optional absent values remain JSON null.
Timestamps must be finite with years 0001–9999; other values refuse without claiming.
Session timezone/DateStyle do not change replay bytes. The SQL returns body length
but suppresses bodies above the caller cap before transferring them to the adapter.

The runtime performs bounded backfill and one claim/sink/ack opportunity per step.
Earlier backfill commits survive later delivery errors; no whole pass is replayed
as one database retry. Explicit record/backfill limits, lease, operation timeout,
busy/idle/retry delays and sink configuration have no deployment defaults.
Shutdown stops new work and finishes or times out the current attempt; dropped or
uncertain work retains durable replay. Missing/failing reporting cannot silently
become successful delivery, and exporter observations are not exact durable totals.
Source audit and compact delivery/history metadata remain retained indefinitely;
no default TTL, physical deletion, external-object erasure or audit pruning is added.

`AuditReportingSettings` requires one positive operation timeout shorter than its
lease and three positive delays. `AuditReporter::step` returns bounded backfill
and delivery observations; `run` applies the busy delay to a delivered record or
incomplete backfill, idle delay only to complete-backfill/no-claim observations,
and retry delay to unavailable/timeout or lost-lease results. Identity, corruption,
size, sink conflict and version refusals return for application intervention.
False shutdown notifications do not shorten polling delays. Fixed optional
reporting run/step spans contain no fields; existing six runtime metric labels
stay unchanged. Durable sink replay and application hosting remain separate checks.

<a id="decision-0107-acceptance-checklist"></a>
### Acceptance checklist

- [x] Generic bounded core identities/records/receipts/ports and public consumer
  tests, preserving the empty normal core dependency tree.
- [x] Forward replay-safe schema, atomic new-audit capture, frozen bounded backfill
  and writer privilege/upgrade contract with real PostgreSQL tests.
- [x] Audited create-only binding, bounded claim/body/ack, stale/expired/generation
  and identity refusals, optional known-abort retries and concurrency/replay tests.
- [x] Explicit runtime/sink integration and stopped/timeout/error/response-loss
  behavior, with a real idempotent reporting-store fixture.
- [x] Runnable application example and runbooks for sink access, migration,
  failure/replay/restore, plus default/all-feature/CI/dependency evidence.

<a id="decision-0107-foundation-evidence"></a>
### Foundation evidence

Core contracts (`7cc3b78`) pass five public-consumer checks and retain an empty
normal dependency tree. Capture schema (`0d36f07`) passes six real PostgreSQL
fixtures for upgrade/replay, writer barrier, late repeatable-read insertion,
reverse commit order, rollback, catalog constraints and restricted writer grants.
Binding/backfill (`2b63ee9`) passes four writer fixtures with concurrent callers,
identity refusals, empty history, bounded lookahead, receipt preservation and
injected known-abort/nonretryable failures. Backfill changes no scheduling data.
Targeted Clippy and commit format/Clippy hooks pass.

Eight representative schema, audit-scope, provisioning, shared-rate, retention and
completion regressions pass. An earlier completion run failed at second attempt
start during concurrent compilation; the diagnostic assertion now includes its
actual refusal (`06ae40e`). The failure did not recur in the eight-test rerun;
its original cause remains unconfirmed. No load or full database suite is claimed.
At that foundation commit, claim/body/ack, sink delivery, runtime integration and
operating evidence remained open; later source/runtime evidence follows below.

Source delivery (`ee1de0d`) and runtime orchestration (`f84e1cc`) now extend that
foundation. All seventeen reporting PostgreSQL tests pass together: the six schema
and four writer fixtures above plus seven delivery fixtures. Delivery coverage
includes exact SQL byte suppression, UTF-8 bounds, canonical/allowlisted JSON,
timezone-independent replay, generation/expiry/identity refusals, SKIP LOCKED,
late lower-ID commits and independent claim/ack retry rollback. Eight runtime
orchestration tests pass with default and all features. The all-feature privacy
capture and eight existing telemetry tests pass, preserving six metric labels.
PostgreSQL all-target Clippy, targeted all-feature runtime Clippy and commit hooks
pass. The generic runner's sink remains an application port: a real idempotent
store fixture, runnable application, operating/CI evidence and final workspace
verification were still required at those commits. Later completion evidence follows.

<a id="decision-0107-completed-reference-evidence"></a>
### Completed reference evidence

The separate application sink and five real dual-store fixtures (`ca6e089`) now
prove insert-or-compare durable acceptance, unchanged duplicate tuples, exact
metadata/body conflicts, INSERT/SELECT-only runtime access, and no held source
writer locks during sink calls. Actual frozen pre-upgrade history backfills with
one-record passes; progress survives a post-commit sink refusal. A failed source
ack, requested shutdown timeout and aborted task all replay accepted records
without overwriting them. Source audit/scheduling state remains unchanged.
Post-commit response loss is modeled after a real commit, not a physical network
partition or database failover.

The runnable command (`ab492ae`) and independent CI workflow (`1b8e510`) implement
explicit migrate/init/configure/once/run modes with bounded pools/operations and
SIGINT/Unix SIGTERM drain. The [reference runbook](../../examples/audit-reporting/README.md)
covers independent role grants, sensitive audit access, migration, unknown outcomes,
replay and coordinated restore/fork identity. The exact CI command
`python3 scripts/check-audit-reporting.py --docker` passed locally: two isolated
stores, repeated setup/binding, actual one-step/continuous delivery, SIGTERM,
specific sanitized refusals, immutable conflict and owned-resource cleanup.
The dual-store nextest override reserves two slots per fixture.

On `1b8e510`, workspace all-target/all-feature check and Clippy, formatting, eight
workspace doctests and the empty normal core dependency tree pass. The final
all-feature runtime selection passes all 22 tests (eight reporting orchestration,
five dual-store, eight SDK and one tracing privacy). Earlier default reporting
and seventeen source PostgreSQL checks are recorded above. Workflow/TOML/Python
parsing and changed documentation links pass. The normal library graph adds no
sink, signal client or exporter dependency; application signal support is dev-only.
No hosted CI, whole-project final acceptance, load run or production deployment is
claimed. M5.06 reference implementation is present; the main goal remains open.

<a id="decision-0107-consequences-and-sources"></a>
### Consequences and sources

This fulfills reporting through a separate application-owned store without
letting reporting reads/mutations become scheduler authority or relying on audit
sequence commit order. Capture adds one compact metadata row per audit and a
migration-time writer barrier; representative overhead/storage acceptance stays
in the later load phase under 0094. No production workload, export-lag SLO or sink
retention/authentication policy is invented. Broader main/hosting/control and
application deployment acceptance remain tracked separately.

PostgreSQL documents [sequence visibility](https://www.postgresql.org/docs/18/functions-sequence.html),
[table lock conflicts](https://www.postgresql.org/docs/18/explicit-locking.html),
and [transactional trigger behavior](https://www.postgresql.org/docs/18/trigger-definition.html).
Related: [retained history](lifecycle.md#decision-0084),
[writer retry coverage](retries.md#decision-0101),
[active design](../0002-wdrr-scheduler-design.md),
[main inventory](../implementation-status.md).

<a id="decision-0118"></a>
## 0118 — Continue polling after unavailable worker writes

Status: Implemented. Amends [0046](#decision-0046) and
[0087](delivery.md#decision-0087).

A storage interruption during worker execution can stop every lane in a pool.
The same failure during dispatch already uses the configured retry delay.
Either side of a commit can produce an unavailable response. A lost response
does not establish whether the attempt started or a completion committed.

Keep the single-claim worker's typed result. In continuous runners only,
an unavailable start, decline, successful or failed completion, retry write
or cancellation acknowledgement pauses that lane for its interruptible
retry delay. Resume dispatch with a fresh token. Keep sibling lanes running.
Leave any outstanding lease to the separately supervised recovery runner.
A committed completion needs no recovery. Applications still own external
idempotency, monitoring and HTTP shutdown. Repeated unavailability may
indicate a persistent fault. Opt-in tracing emits one fixed warning per
unavailable worker write without arguments, error values or identifiers,
preserving the [0088](#decision-0088) privacy boundary.

### Acceptance checklist

- [x] Never invoke the handler on uncertain start or repeat it on uncertain
      completion. Check retained leases and already committed outcomes.
- [x] Preserve the full delay with and without wake hints. Stop promptly
      during backoff and decline a returned claim on external shutdown.
- [x] Keep healthy lanes progressing. Retain error propagation and sibling
      drain for invalid state, policy, decision and other permanent failures.
- [x] Preserve shutdown semantics including reporting failed shutdown declines.
