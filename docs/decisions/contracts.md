# Core contracts and scheduling policy

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0005 — Initial core contract choices](#decision-0005)
- [0006 — Fence and retry value contracts](#decision-0006)
- [0007 — Application handler boundary](#decision-0007)
- [0008 — Outbox publisher boundary](#decision-0008)
- [0009 — Outbox body limit contract](#decision-0009)
- [0010 — Execution timing contract](#decision-0010)
- [0011 — Admission repository boundary](#decision-0011)
- [0012 — Strict WDRR eligibility and bounded traversal proposal](#decision-0012)
- [0013 — Work-conserving strict WDRR and provider flow](#decision-0013)
- [0014 — Provider start rate and concurrency](#decision-0014)
- [0015 — Provider limits value contract](#decision-0015)
- [0016 — User start-rate value contract](#decision-0016)
- [0017 — Bounded claim-to-attempt handoff](#decision-0017)
- [0018 — Unstarted handoff limits value contract](#decision-0018)
- [0019 — Claim and started-attempt boundary](#decision-0019)
- [0020 — Pure strict-WDRR credit decisions](#decision-0020)

<a id="decision-0005"></a>
## 0005 — Initial core contract choices

Status: Accepted for the first Milestone 1 implementation slice. Superseded by: none.

<a id="decision-0005-context"></a>
### Context

The Rust repository had a placeholder function but no scheduler types. The
initial implementation needs stable, application-neutral values before
database tables or workers are introduced. Milestone 0 still owns deployment
limits, deadlines, detailed WDRR eligibility, and service levels.

<a id="decision-0005-decision"></a>
### Decision

- Partition, user, job, worker, lease token, application reference, and payload
  reference identifiers are separate Rust types. They contain opaque UTF-8
  text, must be nonempty, cannot contain NUL, and are bounded to 255 bytes.
  Applications may convert their own UUIDs or other IDs at the boundary.
- `Weight` and `JobCost` are positive `u32` values. A validated `WdrConfig`
  computes `quantum = base_quantum × weight`. Its maximum deficit must cover
  the maximum permitted quantum and job cost and must fit a PostgreSQL
  `BIGINT`. The configuration chooses no deployment defaults.
- User rate scope is explicit: provider, tenant, or namespace. It constructs a
  typed key that contains only the dimensions belonging to that scope.
- Jobs carry a stable ID, partition, effective user, optional original user,
  application reference, positive cost, business deadline, and versioned
  inline bytes or an opaque payload reference. A configuration check validates
  cost and inline byte length before admission. Deadline and policy checks
  that need server time or durable state remain for the PostgreSQL repository.
- The public job and outcome types are transport-neutral. Outcome error codes
  use a bounded identifier. These types do not execute work or imply that a
  database schema, worker, or API already exists.

<a id="decision-0005-consequences"></a>
### Consequences

The public types can be used by future adapters without borrowing one
application's domain model. The 255-byte identifier boundary and linear
quantum rule are now explicit contract choices; changing them later requires
a compatibility review. When a schema is added, its constraints and indexes
must agree with these bounds. No weight or rate default is inferred for a
tenant or provider by this slice.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0006"></a>
## 0006 — Fence and retry value contracts

Status: Accepted for the next Milestone 1 contract slice. Superseded by: none.

<a id="decision-0006-context"></a>
### Context

The initial core contracts did not yet include the coordinator fence or retry
policy named in the milestone plan. PostgreSQL coordination and worker retry
transitions are not implemented. Milestone 0 still owns retry timing, jitter,
failure classification, and deployment limits.

<a id="decision-0006-decision"></a>
### Decision

- `SchedulerFence` is a positive generation bounded by a PostgreSQL `BIGINT`.
  It is distinct from a job's opaque `LeaseToken`. The value type can validate
  a database integer, but only a durable partition transition may increment
  and verify the current fence.
- `RetryPolicy` currently expresses an attempt budget only. It accepts a
  positive `max_attempts` bounded by a PostgreSQL `INTEGER`; the first attempt
  consumes one. `may_retry_after` reports only whether another attempt fits
  the budget after at least one attempt has started.
- The budget does not classify a failure as retryable, compute a delay, permit
  work past a business deadline, or authorize a worker to change durable
  state. Those checks belong to future fenced repository transitions and the
  Milestone 0 retry policy.

<a id="decision-0006-consequences"></a>
### Consequences

Adapters can exchange typed fence generations and validated attempt budgets
without choosing a database implementation or retry algorithm. Schema
constraints must preserve these bounds. No coordinator lease, job retry,
backoff, or external execution behavior is implemented by this document or
its accompanying types.

See the [active design](../0002-wdrr-scheduler-design.md),
[initial core contracts](#decision-0005), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0007"></a>
## 0007 — Application handler boundary

Status: Accepted for the Milestone 1 handler-port slice. Superseded by: none.
Amended by: [0019](#decision-0019), which
separates prestart `ClaimedJob` from the handler's `StartedAttempt` input.

<a id="decision-0007-context"></a>
### Context

Applications must supply provider-specific execution without making the core
depend on a transport, provider SDK, or business payload. A handler call can
have an uncertain external result, while the scheduler's durable job outcome
must be decided by a fenced repository transition. These are different facts.

<a id="decision-0007-decision"></a>
### Decision

- `JobHandler` is an object-safe, asynchronous application interface. Its
  borrowed `StartedAttempt` input carries the stable job ID, payload or
  reference, positive attempt number, and lease context. Its boxed, `Send`
  future does not require a particular async runtime or external crate.
- Applications configure provider-client timeouts and interpret their errors in
  the handler. The scheduler's independent outer `handler_timeout` budgets the
  whole handler future and does not classify transport errors; see
  [0081](lifecycle.md#decision-0081).
- A handler returns `HandlerOutcome`: success, retryable failure with a bounded
  error code, or terminal failure with a bounded error code. It cannot return
  scheduler-only states such as already completed or expired.
- The future worker must durably mark attempt start before invoking a handler.
  After it returns, a fenced repository transition rechecks the current lease,
  deadline, cancellation, and retry policy before recording a durable
  `JobOutcome`. A handler's `Retryable` result alone never authorizes a retry.
- External calls run outside PostgreSQL transactions and may repeat after an
  uncertain failure. Applications should pass the stable job ID as a provider
  idempotency key where supported.

<a id="decision-0007-consequences"></a>
### Consequences

Provider adapters can be selected dynamically without binding the crate to an
executor or transport. The boxed future has a small per-call allocation; the
boundary prioritizes object-safe integration over a zero-allocation generic
handler. This slice supplies no worker loop, timeout, durable transition, or
external execution implementation.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0008"></a>
## 0008 — Outbox publisher boundary

Status: Accepted for the Milestone 1 outbox-port slice. Superseded by: none.

<a id="decision-0008-context"></a>
### Context

The scheduler needs a transport-neutral way to deliver committed lifecycle
events. Delivery can succeed while the process crashes before marking the
outbox row published. The public port must preserve a stable deduplication key
without making a broker or cache authoritative.

<a id="decision-0008-decision"></a>
### Decision

- `OutboxEnvelope` carries a bounded opaque `DeliveryId`, job ID, positive
  database-bounded transition version, bounded event-type identifier, nonzero
  payload-format version, and opaque bytes. It deliberately does not implement
  `Debug`, to avoid accidentally formatting event bodies into logs.
- The terminal completion repository creates the envelope and a deterministic delivery ID in
  the same PostgreSQL transaction as the job transition. The same committed
  envelope and ID are reused for every publication attempt.
- `OutboxPublisher` is an object-safe asynchronous application port. It sends
  outside a PostgreSQL transaction using an application-chosen transport.
  `Ok(())` means the transport accepted the delivery; a separate durable step
  marks the row published. A sanitized error code leaves the row pending.
- A crash after transport acceptance but before the durable mark can produce
  another delivery with the same ID. Consumers must deduplicate by delivery
  ID. The port promises neither exactly-once delivery nor consumer processing.

<a id="decision-0008-consequences"></a>
### Consequences

The core has no broker dependency. The [body limit contract](#decision-0009)
provides structural validation for new events, but the numeric limit remains
a Milestone 0 decision. Event catalog, body encoding, sensitive-data limits,
delivery retry/poison policy, and other lifecycle events remain later work.
The PostgreSQL schema and terminal completions insert durable outbox rows.
The [dispatch adapter](lifecycle.md#decision-0035) claims, publishes,
and acknowledges one row at a time. The [runtime loop](runtime.md#decision-0043)
adds continuous polling and caller-configured delays. Poison-event policy
remains application work.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0009"></a>
## 0009 — Outbox body limit contract

Status: Accepted for the Milestone 1 outbox-contract slice. Superseded by: none.

<a id="decision-0009-context"></a>
### Context

An unconstrained event body can inflate durable outbox storage and publication
work. The initial publisher port carries opaque bytes but has no persistence
path or default body-size policy yet.

<a id="decision-0009-decision"></a>
### Decision

- `OutboxLimits` holds a positive, PostgreSQL-`BIGINT`-bounded maximum body
  length. No numeric default is embedded in the crate; Milestone 0 must choose
  deployment-specific limits and retention policy.
- A future repository validates each **new** `OutboxEnvelope` against the
  configured limit before inserting the event in the same transaction as its
  job transition. An oversized body rejects that transition atomically; it
  must not commit a terminal job state without its required outbox record.
  Required lifecycle events must have an encoding that fits the configured
  limit; a rejected transition needs an operationally visible error and retry
  after policy or encoding is corrected, never silent event truncation.
- Publication does not revalidate body size. An event already committed under
  an older policy remains deliverable after the configured limit shrinks.
- This validation concerns byte length only. Applications remain responsible
  for event encoding, versioning, and sensitive-data policy.

<a id="decision-0009-consequences"></a>
### Consequences

Successful completion validates the body before its transactional outbox
insert. Other new event paths must do the same. The
[publisher loop](runtime.md#decision-0043) drains committed rows without applying
a new body limit. A size cap does not replace outbox backlog, retention, or
database-capacity controls.

See the [publisher boundary](#decision-0008),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0010"></a>
## 0010 — Execution timing contract

Status: Accepted for the Milestone 1 worker-timing slice. Superseded by: none.

Amended by [0081](lifecycle.md#decision-0081) for
application timeout ownership and the handler-budget naming contract.

<a id="decision-0010-context"></a>
### Context

An external attempt must not be allowed to run indefinitely under a finite
job lease. Workers also need a maximum lifetime so repeated renewals cannot
extend a lease without bound. The repository now stores leases and their
claim-time maximum deadline; the single-claim worker now exists, and Milestone 0 has not
chosen deployment-specific durations.

<a id="decision-0010-decision"></a>
### Decision

- `ExecutionTiming` carries a positive handler execution timeout, initial job
  lease duration, and maximum lifetime measured from initial lease creation.
- The handler timeout must be strictly shorter than the initial lease
  duration. The initial lease duration may equal, but cannot exceed, the
  maximum lifetime; equality means no extension beyond the initial lease.
- No duration default or safety margin is hard-coded. Milestone 0 must set
  operational bounds and account for attempt-start latency, cancellation,
  network delay, renewal cadence, and clock uncertainty.
- Lease deadlines and expiry checks use PostgreSQL server time, not a
  replica's wall clock. The [single-claim worker](runtime.md#decision-0044)
  enforces the handler execution timeout;
  this value type alone does not. A current lease token is required for
  renewal and future completion.

<a id="decision-0010-consequences"></a>
### Consequences

Adapters can validate a basic timing relationship without choosing an async
runtime. This check does not prove that a provider call finishes before lease
expiry: pauses, slow cancellation, and uncertain external outcomes remain
possible. The PostgreSQL renewal adapter tests the persisted maximum and stale
token; the runtime worker tests timeout enforcement, while broader takeover
races remain milestone work.
Numeric duration ranges remain Milestone 0 decisions.

See the [active design](../0002-wdrr-scheduler-design.md),
[handler boundary](#decision-0007), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0011"></a>
## 0011 — Admission repository boundary

Status: Accepted for the Milestone 1 admission-port slice. Superseded by: none.

<a id="decision-0011-context"></a>
### Context

Application replicas must be able to retry admission after a timeout without
allocating another FIFO position or charging capacity twice. A storage failure
near commit can leave the caller uncertain whether the first attempt succeeded.
The crate has a `NewJob` contract but no durable repository or schema yet.

<a id="decision-0011-decision"></a>
### Decision

- `AdmissionRepository` is an object-safe asynchronous port. Its `admit`
  operation owns the durable transaction and returns a success outcome only
  after a definitive committed result is known.
- `Accepted` means a new job, FIFO position, and capacity charge committed.
  `AlreadyPresent` means a retained job with the same ID and identical
  immutable `NewJob` fields was admitted earlier; it does not allocate or
  charge again. Reusing a retained ID with different input is a conflict.
  A payload reference is compared by its stored version and key, not by
  dereferencing application-owned content. The future schema must preserve
  enough canonical input to detect differences even if PostgreSQL timestamp
  precision or payload storage differs from the in-memory representation.
- The repository checks retained admission before current deadline and policy
  checks, so a late retry of the original request resolves to `AlreadyPresent`
  even after policy or time has changed. A new request is validated with
  PostgreSQL server time and authoritative policy/capacity state.
- An unavailable result can be ambiguous if the connection fails near commit.
  Callers retry with the **same** job ID to resolve it; they must not infer that
  no row was committed. Error display stays sanitized.
- Redis and event publication are outside the admission transaction. Any
  required outbox event is inserted transactionally with admission.

<a id="decision-0011-consequences"></a>
### Consequences

The port expresses the retry contract but does not implement it. Milestone 0
still decides job-ID uniqueness scope, idempotency retention, and policy
details; Milestone 2 must provide a PostgreSQL implementation and concurrent
integration tests for duplicate requests, conflicting input, quota accounting,
deadlines, and uncertain commit recovery.

See the [active design](../0002-wdrr-scheduler-design.md),
[core contract](#decision-0005), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0012"></a>
## 0012 — Strict WDRR eligibility and bounded traversal proposal

Status: Superseded by [0013](#decision-0013). Historical
proposal; not an implementation contract.

<a id="decision-0012-context"></a>
### Context

The active design specifies positive cost, bounded deficit, one quantum per
visit, per-user/provider FIFO, and a persisted cursor. It leaves the exact
behavior of temporarily ineligible queues and bounded scans open. These rules
must be fixed before a PostgreSQL claim engine or reference model can be
implemented: different choices change fairness, database work, and recovery
after a coordinator failover.

<a id="decision-0012-proposed-policy"></a>
### Proposed policy

1. A queue with a pending head belongs to its partition's durable ring even
   while its head is leased, retry-waiting, held, or user-rate-limited. An empty
   queue leaves the ring and resets its deficit to zero. New work on an empty
   queue joins at the ring tail with zero deficit.
2. Eligibility is checked from authoritative state at the claim decision.
   An expired head is transitioned or skipped for bounded expiry maintenance,
   not dispatched. A user-rate-limited, leased, retry-waiting, held, paused, or
   otherwise unready queue receives **no quantum** on that traversal. Its
   existing bounded residual deficit is retained, and the cursor moves on.
   Waking does not grant credit for missed visits.
3. A ready queue receives one quantum, capped at `max_deficit`, when a new
   visit begins. If its FIFO head fits, the claim spends that head's positive
   cost. The cursor may stay on that queue for a later provider opportunity
   if the leased head has completed, the next head is ready, and it fits the
   *remaining* deficit. A still-leased head makes the queue ineligible and
   causes the next traversal to move on. Retaining the cursor continues the
   same visit: it does not add another quantum at the next opportunity. The
   visit phase is durable alongside the cursor and deficit.
4. If the ready head costs more than the resulting deficit, the queue spends
   nothing and the cursor advances. It retains its bounded deficit and may
   gain another quantum on its next visit. A head above `max_deficit` is
   invalid configuration/admission, never a reason to spin indefinitely.
5. When the provider-wide rate slot or concurrency limit blocks all starts,
   the coordinator does not traverse queues or add credit merely to fill idle
   time. It returns the next known wake condition. This differs from the
   active design's suggestion that traversal may continue between provider
   opportunities; approval of this proposal would update that text.
6. A claim invocation examines at most a configured positive number of ring
   entries. That budget counts skipped entries and visits that only build
   deficit. It persists any changed deficit, cursor, and visit phase
   atomically. Exhausting the budget returns **continue**, not **idle**; the
   coordinator resumes from that position. A full pass with ready but
   over-cost heads also continues until credit can make progress. Only a
   pass with no currently eligible work may wait for a known wake time or the
   periodic PostgreSQL poll.
7. Redis may wake a coordinator or hint that a queue changed. It cannot
   choose a queue ahead of the persisted strict-mode cursor or suppress the
   authoritative traversal. PostgreSQL remains the source of ring membership,
   readiness, credit, and the claim decision.

<a id="decision-0012-consequences-and-trade-offs"></a>
### Consequences and trade-offs

Retaining residual credit across a temporary wait avoids throwing away earned
service, but a newly ready queue can spend its pre-wait residual. The cap on
deficit bounds that effect; it does not promise equal wall-clock service for
queues with different readiness. Resetting credit on every wait would reduce
that burst but penalize queues that briefly hit a rate slot or retry delay.

Pausing traversal when a provider-wide ceiling blocks starts avoids database
updates that cannot produce a claim. It may require extra visits when the
provider becomes available and a head costs more than one quantum. The
configured cost-to-quantum ratio, scan budget, and active-ring size therefore
need load tests; this proposal chooses no numeric defaults.

This policy does not change the strict-mode serialization or allow Redis to
become authoritative. It still needs transactional lock-order and fencing
tests in Milestone 3.

<a id="decision-0012-synthetic-acceptance-scenarios"></a>
### Synthetic acceptance scenarios

The reference model and PostgreSQL tests should cover at least:

- Equal-cost, continuously backlogged queues with immediate lease completion
  and weights 1 and 2 approach a 1:2 dispatch share over repeated complete
  turns. A retained cursor cannot add quantum twice within one visit.
- A head costing more than one quantum eventually runs after enough visits;
  a bounded scan cannot report idle while this work can make progress.
- A sleeping queue gains no credit while asleep, retains at most its prior
  capped residual, and rejoins without overtaking its own FIFO head.
- Empty-to-nonempty admission begins with zero deficit at the ring tail.
- Provider-wide rate/concurrency blocking leaves cursor and deficits
  unchanged. Cross-provider user-rate blocking skips only the affected user.
- Budget exhaustion, coordinator restart, lost Redis hints, and queue wake-up
  all resume from durable cursor/phase state without losing a ready queue.

For an exact over-cost vector, take one ready queue with quantum 2, head cost
5, maximum deficit 6, and a scan budget of one entry. Consecutive visits
persist deficits 2, then 4, then 6; only the third visit claims the head and
leaves deficit 1. The first two invocations return **continue**, never **idle**.
These values are test fixtures, not proposed deployment defaults.

<a id="decision-0012-review-before-acceptance"></a>
### Review before acceptance

Confirm or change two policy choices: retain bounded residual credit across
temporary ineligibility, and freeze traversal while a provider-wide ceiling
blocks starts. Then select a scan budget and cost-to-quantum range using a
synthetic benchmark profile. Until this review is complete, the active design
remains authoritative where it is explicit and this document remains a
proposal, not implemented behavior.

See the [active design](../0002-wdrr-scheduler-design.md),
[architecture decisions](../0001-architecture-decisions.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0013"></a>
## 0013 — Work-conserving strict WDRR and provider flow

Status: Accepted for strict-mode Milestone 0 semantics. Numeric performance
targets and deployment limits remain open. Superseded by: none.

The later [rate/concurrency decision](#decision-0014)
clarifies that provider/user start-rate slots are charged at fenced attempt
start, not at candidate claim.
The [bounded handoff policy](#decision-0017)
clarifies that strict WDRR orders committed claims, while stalled or declined
handoffs may change actual provider call-start order.

<a id="decision-0013-context"></a>
### Context

The [earlier proposal](#decision-0012) defined
sleeping credit and bounded traversal, but suggested freezing traversal when
the provider-wide rate or concurrency ceiling was closed. That could leave a
provider start opportunity unused while a coordinator discovers the next
eligible queue or builds enough deficit. The scheduler must keep provider
starts smooth under sufficient eligible demand, and one blocked user's FIFO
must not stop another user's FIFO.

<a id="decision-0013-decision"></a>
### Decision

- The measured flow is **provider call starts**, not enqueue rate or provider
  completions. One strict partition reserves smooth start slots from
  PostgreSQL server time; attempt-start authorizations never occur early or
  create a catch-up burst.
  When enough independent, ready users and provider concurrency are available,
  the coordinator should fill successive configured start slots. Exact slot
  utilization and acceptable gaps are Milestone 0 performance targets, not a
  promise of perfect timing under database stalls or failover. The configured
  rate is a ceiling, not a minimum when eligible demand is absent.
- A user with a leased, retry-waiting, held, paused, expired, or
  user-rate-limited head is skipped without quantum or provider-rate charge.
  The coordinator continues from its durable ring cursor and may claim a
  different eligible user's head. A blocked user does not logically block
  other users in that provider partition or another provider partition.
  Users still contend for shared provider capacity under WDRR; this is not
  guaranteed zero latency or independent throughput per user.
- A nonempty user's queue remains in its durable ring during a temporary
  wait, retains only its bounded residual deficit, and earns no credit while
  ineligible. Waking grants no missed visits. Empty queues leave the ring and
  reset deficit; new work joins at the tail with zero deficit.
- On a new eligible visit, add quantum once, capped at `max_deficit`. Spend
  positive FIFO-head cost only on a committed claim. A retained cursor does
  not add quantum again in the same visit; if its head is still leased at the
  next opportunity, skip it. A ready over-cost head keeps its bounded credit
  and advances the cursor until later visits can fund it.
- Every bounded preparation transaction has a configured positive scan
  budget. Budget exhaustion with unresolved possible work means **continue
  promptly**, not **idle**. Persist cursor, visit phase, and changed deficits
  atomically so another coordinator can resume after failover. A blocked or
  costly queue cannot consume an unbounded transaction or hide later ready
  queues. The separate claim transaction consumes one prepared head under
  fresh locks.
- A closed provider-wide slot forbids a new start, but does not require the
  coordinator to freeze all selection work. It may do bounded PostgreSQL-
  authoritative traversal to prepare at most the next candidate ahead of
  the known slot or concurrency release. Such preparation consumes no
  provider/user rate slot or in-flight reservation and stops once a candidate
  is prepared. A queue-local ready visit during preparation may add its one
  bounded quantum; the persisted visit phase prevents adding it again when
  the slot opens. Readiness observed during preparation is provisional: the
  fenced claim transaction rechecks head, deadline, cost, prospective user
  rate, prospective provider rate, and concurrency; fenced attempt start
  rechecks and charges both rate slots.
  If it is no longer eligible, traversal continues promptly to another user.
  Preparation is an optimization, not a second authority or a license to
  accumulate unlimited credit while the provider is closed.
- Redis can wake a coordinator or provide a hint, but cannot reorder strict
  WDRR ahead of the durable cursor or make an eligible queue invisible.

<a id="decision-0013-preconditions-and-trade-offs"></a>
### Preconditions and trade-offs

Equal per-user rate settings alone do not guarantee a full provider stream.
The aggregate eligible user rate must cover the provider start rate, enough
FIFO heads must be ready, the one-in-flight-head rule and provider concurrency
must allow starts, and claim processing must keep up with the slot interval.
Long handler calls, shared provider ceilings, PostgreSQL stalls, and failover
can create gaps. Completions can vary even when starts are smooth.

Bounded preselection can reduce an idle gap, but it adds PostgreSQL reads or
writes. Its benefit must be measured against claim latency, lock waits, and
database I/O; a cache hint alone cannot satisfy correctness. Retaining
residual deficit through a short wait can produce a bounded post-wake service
burst, but it does not let a sleeping queue accumulate new credit.

<a id="decision-0013-required-verification"></a>
### Required verification

- With synthetic sustained eligible demand, measure provider-start slot
  utilization, start-gap distribution, claim p95/p99, and database work.
  Distinguish gaps caused by no eligible demand or full concurrency from gaps
  caused by traversal or database delay. Choose numeric acceptance thresholds
  in Milestone 0 before a cutover.
- Hold, rate-limit, lease, and retry one user while another is ready. The
  second user must continue to receive eligible provider opportunities. When
  its own rate and available concurrency suffice and its heads complete before
  the next slot, it should fill the provider slots by itself. The first user
  receives no new credit or provider reservation while blocked.
- Include mixed weights and costs, a head needing several quantum visits,
  a scan budget smaller than the active ring, lost Redis hints, a candidate
  becoming stale before its slot, and coordinator takeover during preparation.
- Verify provider-wide rate and concurrency ceilings are never exceeded and
  a missed slot cannot cause a catch-up burst.

For a synthetic isolation vector, give a provider one start slot per second,
two backlogged users with equal one-per-second user limits, and immediately
completing heads. Hold the first user before the first slot. The second user
can take each successive slot; the held user takes none and earns no new
quantum. These rates illustrate the test, not deployment defaults.

The remaining Milestone 0 work chooses numeric ranges, scan budget, target
slot utilization and queue-age bounds, and the representative synthetic load
profile. The [pure WDRR decision tests](#decision-0020)
cover blocked-user progress in a small reference ring. The
[claim](postgres.md#decision-0028) and
[attempt-start](postgres.md#decision-0029) adapters now cover their durable
transactions; coordinator dispatch and provider-call flow tests remain open.

See the [active design](../0002-wdrr-scheduler-design.md),
[architecture decisions](../0001-architecture-decisions.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0014"></a>
## 0014 — Provider start rate and concurrency

Status: Accepted Milestone 0 policy. Superseded by: none.

The [value contract](#decision-0015) validates
independent provider limits. The later
[attempt-start adapter](postgres.md#decision-0029) implements durable
start-rate authorization. [Audited interval updates](operations.md#decision-0065)
now implement the conservative rate-reconfiguration rule with a persisted
last-start anchor and policy version. [Operational controls](operations.md#decision-0067)
now implement versioned concurrency reconfiguration without revoking reservations;
the unchanged unstarted cap bounds the minimum accepted maximum.

<a id="decision-0014-context"></a>
### Context

A provider needs two independent limits: how often calls may start and how
many calls may overlap. Advancing a rate clock at attempt start is compatible
with a long-running call only if a separate concurrency permit remains held.
The earlier [active design](../0002-wdrr-scheduler-design.md) reserved both user
and provider smooth-rate slots at claim. That conservatively limits claims,
but a delayed or lost worker can waste a slot, and claim spacing does not
necessarily describe actual call-start spacing. The accepted
[provider-flow policy](#decision-0013) measures starts.

<a id="decision-0014-decision"></a>
### Decision

- Each `(namespace, tenant, provider)` strict partition configures a positive
  `start_rate` and a positive integer `max_in_flight` independently. The
  configured user start-rate ceiling retains its explicit cross-provider
  scope. WDRR weight controls relative selection under contention; none of
  these settings substitutes for another.
- A provider start-rate slot authorizes one **new external attempt**. After a
  fenced worker attempt-start transaction commits, the next start slot becomes
  available according to the configured smooth interval, regardless of when
  that call finishes. Provider and scoped-user rate state is authoritative in
  PostgreSQL and shared across replicas. The attempt-start transaction checks
  current mode, cancellation, deadline, lease token, and both rate scopes,
  advances both slots atomically, and records the attempt marker. Only then
  may the worker invoke the provider outside the transaction.
- A claim is a candidate lease, not an external call start. It reserves one
  provider in-flight permit and the user's FIFO head, but does **not** consume
  a start-rate slot. Claim-time rate eligibility is provisional; a worker
  must recheck it at attempt start because configuration or another provider
  sharing the user-rate scope may have changed the slot. The claim path must
  bound unstarted leases so they cannot exhaust concurrency indefinitely or
  turn a stalled worker into a permanent provider-wide blocker.
- An in-flight permit remains held from claim through the call and until the
  fenced completion, retry transition, cancellation, or safe lease recovery
  releases it exactly once. Starting a call never releases this permit.
  Conversely, completing a call does not advance or refund a start-rate slot.
  A rate slot committed just before a worker failure may be conservatively
  lost even if no network call occurred; it cannot be refunded on uncertainty.
- A new attempt needs **both** an available start slot and an available
  in-flight permit. If rate is due but concurrency is full, wait for a permit;
  completion does not create a catch-up burst. If concurrency is free but rate
  is not due, do not start early. The next eligible user can take a subsequent
  slot when a different user is held or rate-limited, subject to shared
  capacity and the strict WDRR cursor.
- Configuration changes are durable, versioned, and audited. A lower
  `max_in_flight` blocks new leases while the current reservation count is at
  or above the new limit; it does not cancel running calls or revoke valid
  leases. A lower rate applies to future start authorizations without a burst.
  On any rate update, the next authorization is no earlier than database time,
  the previously committed next slot, and the last authorized start plus the
  new interval. This conservative rule can delay the benefit of a rate
  increase, but grants no accumulated credit for downtime or old settings.
  Explicit pause/drain controls are distinct from setting either positive
  limit to zero.

For example, a synthetic provider configured for one start per second and two
in-flight calls may start a second call at the next second while the first is
still running. It cannot start a third call until a permit is released, even
if further rate slots have passed; that release permits at most the next
normally spaced start, not a backlog of missed starts.

<a id="decision-0014-handoff-policy"></a>
### Handoff policy

The [bounded handoff policy](#decision-0017) defines
the short nonrenewable deadline, cap on unstarted claims, prompt decline when
a slot changes, and fenced release with bounded WDRR cost refund. These are
required transaction and failure-recovery semantics, not optional tuning.
Milestone 0 still must select and validate operational ranges for the cap,
timeout, and remaining-lease margin before deployment. Do not
implement the former claim-time rate-reservation wording.

<a id="decision-0014-verification-and-consequences"></a>
### Verification and consequences

Test long and short calls, rate-limited and held users, cross-provider user
rate contention, worker death before and after the attempt marker, changing
limits with active leases, and coordinator/worker replica churn. Assert that
attempt-start records never exceed either smooth-rate ceiling, in-flight
reservations never exceed the configured maximum on new claims, releases
occur once, and missed slots do not create bursts. Measure actual provider
call-start gaps separately from database attempt-start timestamps; worker
delay or failure between commit and the network call means authorization
spacing cannot guarantee perfect network-call spacing or exactly-once
execution.

See the [architecture decisions](../0001-architecture-decisions.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0015"></a>
## 0015 — Provider limits value contract

Status: Accepted for a Milestone 1 structural contract. Superseded by: none.

<a id="decision-0015-context"></a>
### Context

[Decision 0014](#decision-0014) separates the provider
start-rate ceiling from the provider in-flight ceiling. Applications need a
validated, transport-neutral way to supply both values without implying that
the scheduler can yet enforce them. Milestone 0 has not selected deployment
defaults or operational maxima.

<a id="decision-0015-decision"></a>
### Decision

- `ProviderLimits` represents one provider partition's positive start
  interval and positive `max_in_flight` count. Its constructor takes a Rust
  `Duration` and a `u32`; no default is supplied. This is distinct from
  `SchedulerConfig`, which holds crate-wide admission and WDRR bounds.
- The start interval is rounded **up** to whole microseconds and stored as a
  positive integer no larger than PostgreSQL `BIGINT`. The accessor returns
  the normalized interval. Thus a sub-microsecond input cannot silently
  become zero or a shorter interval. The schema and
  [attempt-start transaction](postgres.md#decision-0029) preserve this
  normalized value.
- `max_in_flight` counts leased provider reservations, including those whose
  attempts have not started. `ProviderLimits` does not allocate permits,
  authorize starts, manage versions, or change policy at runtime. Durable
  configuration and transactional enforcement remain Milestones 2–4.

<a id="decision-0015-consequences"></a>
### Consequences

The two ceilings can be configured independently through the public crate
facade, while zero and unrepresentable intervals fail validation. Tests cover
rounding, independent values, and the largest representable interval. The
chosen microsecond representation is a storage contract, not a useful
production default; Milestone 0 must still choose sensible ranges and the
unstarted-lease handoff. No PostgreSQL schema, worker, or rate limiter is
implemented by this value type.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0016"></a>
## 0016 — User start-rate value contract

Status: Accepted for a Milestone 1 structural contract. Superseded by: none.

<a id="decision-0016-context"></a>
### Context

The active design gives each effective user a configurable start-rate scope
independent of a provider partition. The existing
[provider limits contract](#decision-0015) validates a
positive smooth start interval, but did not provide an equivalent user-rate
value. The two rates must not diverge in precision or validation behavior.

<a id="decision-0016-decision"></a>
### Decision

- `UserRateLimit` holds one positive minimum interval between authorized
  starts for a scoped effective user. It accepts a Rust `Duration`, rounds up
  to whole microseconds, and rejects a value larger than PostgreSQL `BIGINT`
  microseconds. It has no deployment default or operational maximum yet.
- Provider and user intervals use one private validation representation, so
  neither can silently round down or accept a zero interval. The existing
  `ProviderLimits` constructor and public accessor remain unchanged.
- `UserRateScope` continues to construct the rate key separately. For example,
  `tenant_global` uses the same user-rate key across two provider partitions
  in one tenant. The value type neither chooses a scope nor enforces a limit.
- The [PostgreSQL attempt-start transaction](postgres.md#decision-0029) authorizes both provider
  and scoped-user slots atomically. A candidate claim must not charge either
  slot; a value contract does not change the open unstarted-lease handoff in
  [decision 0014](#decision-0014).

<a id="decision-0016-consequences"></a>
### Consequences

Applications can validate a user ceiling without tying it to a particular
provider or replica. Tests cover boundary values, conservative rounding, and
shared tenant-scoped keys across providers. Durable configuration, policy
versions, rate-state migration on scope changes, and transaction enforcement
remain future work; Milestone 0 still chooses operational ranges and defaults.
This change does not implement a rate limiter or the claim engine.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0017"></a>
## 0017 — Bounded claim-to-attempt handoff

Status: Accepted Milestone 0 policy; operational ranges and remaining
handoff transitions are open.
Superseded by: none.

<a id="decision-0017-context"></a>
### Context

[Decision 0014](#decision-0014) reserves provider
in-flight capacity at claim but charges provider and scoped-user start-rate
slots only at fenced attempt start. A worker can stop, stall, or find that a
shared user-rate slot changed between those transactions. Without a bounded
handoff, unstarted leases can occupy every provider permit, and a released
claim can lose WDRR credit despite never starting an external call. The
existing [worker timing contract](#decision-0010) bounds
the overall job lease but not this shorter handoff.

The provider partition is the shared dispatch lane for its user FIFO queues:
it owns WDRR selection, rate, concurrency, wake-up state, and inspection. It
does not stage selected jobs in a second durable provider FIFO. Such a backlog
could preserve stale order after user eligibility or policy changes and make
one user's work delay another's. The bounded provisional candidate allowed by
[decision 0013](#decision-0013) is not another queue;
it is revalidated before claim and attempt start.

<a id="decision-0017-decision"></a>
### Decision

1. A partition has a positive `max_unstarted` count no greater than its
   `max_in_flight`, plus a positive, nonrenewable `handoff_timeout`. Claim only
   when an identified worker is ready to receive the lease, the prospective
   rate slots are due, both capacity counts allow it, and the selected FIFO
   head is eligible. The fenced claim transaction debits job cost, advances
   WDRR, increments both reservation counts, and stores a unique lease token,
   claim time, and handoff deadline. It charges neither rate slot nor attempt.
   A queue with an unstarted leased head earns no further quantum. The
   handoff cap limits speculative claims; its numeric value is not a default.
2. The worker promptly performs a short attempt-start transaction using
   PostgreSQL server time and the current job token. It locks authoritative
   partition and scoped-user rate state in the documented order, rechecks
   mode, cancellation, deadline, handoff deadline, policy version, and both
   slots. If all checks pass, it charges both rate slots, records the attempt
   marker and count, and decrements only `unstarted` in the same commit.
   `in_flight` remains reserved until fenced completion or safe recovery.
   The external call follows the commit, outside the transaction. A failed
   or delayed network call after the marker is an uncertain attempt; its rate
   slots cannot be refunded.
3. If a slot or mode changed before attempt start, the worker does **not**
   wait while holding a provider permit. It atomically declines the unstarted
   lease: invalidate its token, return the same FIFO head to pending, release
   both reservation counts once, and refund the debited job cost to that
   queue's deficit, capped by its current `max_deficit`. With unchanged
   policy this restores the pre-claim balance; a reduced cap may truncate the
   refund and must be audited. No attempt or rate slot is charged. Preserve
   the durable ring cursor and visit phase—do not grant another quantum or
   rewind other users' service. Persist an authoritative next-eligibility
   hint from the current policy to prevent immediate claim/decline churn;
   revalidate that hint when considering the queue again. A provider-wide
   slot delay yields a partition wake time, not a fake job deadline.
4. An unstarted lease expires at its handoff deadline and cannot be renewed
   before attempt start. A bounded PostgreSQL reaper performs the same fenced,
   idempotent decline and cost refund if the worker disappears. A late worker
   must fail its token check and cannot call the provider. Cancellation or
   business expiry instead takes its appropriate terminal path, releasing
   reservations and updating FIFO, counters, audit/outbox, and any residual
   credit consistently. An empty queue resets its deficit as usual.
5. The handoff timeout must leave enough of the existing job lease for a
   provider request and an explicit safety margin. Attempt start refuses a
   lease whose remaining lifetime is insufficient. The current maximum lease
   lifetime remains measured from initial claim; this policy does not
   silently extend it. Milestone 0 must select and validate operational
   timeout and margin ranges before worker implementation.

<a id="decision-0017-fairness-and-capacity-limits"></a>
### Fairness and capacity limits

Cost refund preserves a temporarily leased queue's bounded credit without
giving it missed visits. It cannot retroactively reorder a claim that was
followed by other claims. Thus strict WDRR remains exact for **committed claim
decisions**; actual call-start order can differ when a worker stalls or a
prestart lease is declined. This is the accepted strict-mode fairness boundary,
not an implementation detail. Provider start-rate ceilings apply to fenced
attempt authorizations; actual network starts must be measured separately
because a worker may be delayed after authorization. If exact WDRR ordering of
*actual starts* is required later, the current two-transaction claim/worker
handoff is insufficient; an atomic select-and-start authorization path needs
a new design decision and verification.

A stalled worker may temporarily hold one permit until its handoff deadline.
With `max_in_flight = 1`, no design that reserves that only permit at claim
can let another user start before release; the bound is the handoff timeout.
With more capacity, other ready workers and users can progress while one
unstarted lease is stuck, subject to `max_unstarted` and shared provider
ceilings. This is bounded interference, not zero latency or a guarantee that
all provider slots fill during worker failure. Provider/user rate slots are
still globally serialized at attempt start, so released claims cannot create
a catch-up burst.

<a id="decision-0017-required-implementation-verification"></a>
### Required implementation verification

- Simulate a worker dying before the attempt marker, another dying after its
  commit but before the network call, and a stale worker racing the handoff
  reaper. Assert exactly-once reservation release, token fencing, no rate or
  attempt charge before the marker, and no refund after it.
- Race two provider partitions for one tenant-global user rate slot. The
  losing worker must decline promptly; a different eligible user can take a
  later provider opportunity without an early call or extra quantum.
- Hold one unstarted lease while another ready worker and user progress with
  spare concurrency. Repeat at concurrency one and verify the stall ends by
  the handoff deadline rather than claiming immediate isolation.
- Repeatedly decline an over-cost or high-weight head, including after a
  policy change and cursor movement. Check bounded deficit, no duplicate FIFO
  lease, eventual service under sustained eligibility, and no unbounded
  claim/decline loop.
- Test cancellation, deadline expiry, pause/drain, scoped-user policy change,
  coordinator takeover, lost Redis hints, and the boundary where remaining
  lease time is too short to start a provider request.

Milestone 0 still needs numeric choices for `max_unstarted`, timeout, safety
margin, scan budget, and acceptable provider-start gaps. The
[value contract](#decision-0018) validates structural
cap and timing relationships without choosing operational values. Claim and
attempt-start transitions now implement the initial reservation and marker;
prompt decline and expired unstarted recovery are implemented; post-start
recovery and the worker remain open. Pure
[credit tests](#decision-0020) cover capped refund, not
fenced once-only release or crash recovery.

See the [active design](../0002-wdrr-scheduler-design.md),
[work-conserving policy](#decision-0013), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0018"></a>
## 0018 — Unstarted handoff limits value contract

Status: Accepted for the Milestone 1 handoff-configuration slice.
Superseded by: none.

Amended by [0081](lifecycle.md#decision-0081) for
application timeout ownership and the handler-budget naming contract.

<a id="decision-0018-context"></a>
### Context

The accepted [handoff policy](#decision-0017)
requires a cap on unstarted claims, a short nonrenewable handoff deadline, and
enough remaining job lease time for one handler invocation and a safety margin.
The repository now has durable claims and attempt-start authorization, but no
worker or recovery path; Milestone 0 has not selected operational values.

<a id="decision-0018-decision"></a>
### Decision

- `HandoffLimits` validates a positive `max_unstarted` no greater than the
  supplied provider `max_in_flight`. This is a structural configuration check;
  a later decrease in provider capacity blocks new claims until current
  reservations fall below the new limit, without revoking valid leases.
- `handoff_timeout` and `safety_margin` must be positive. Both are rounded up
  to whole microseconds and must fit a PostgreSQL `BIGINT` microsecond value.
  Rounding never grants a shorter handoff or margin than requested.
- The normalized handoff timeout plus handler execution timeout plus normalized
  safety margin must fit the initial lease duration. The requirement is rounded
  up and the available lease budget down to whole microseconds for this check,
  so storage precision cannot manufacture extra budget. Checked arithmetic
  rejects overflow. The maximum lease lifetime still begins at initial claim
  and is not extended by a failed handoff.
- No numeric defaults or maximum recommended values are embedded in the core.
  Milestone 0 must select realistic ranges and verify throughput and bounded
  interference. A future worker must still check *actual remaining* lease
  time at attempt start using PostgreSQL server time; constructing this value
  does not reserve a permit, create a lease, authorize a call, or recover one.

<a id="decision-0018-consequences-and-verification"></a>
### Consequences and verification

This contract prevents obviously unsafe configurations at the application
boundary, including a cap greater than provider capacity or an initial lease
that cannot contain the declared handoff and request budget. It does not prove
provider-start utilization or isolation when capacity is one. Runtime tests
must race worker start with handoff expiry, verify current lease tokens,
release reservations once, and distinguish prestart refund from an uncertain
post-start attempt.

See the [execution timing contract](#decision-0010),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

[0068](operations.md#decision-0068) now treats the caller cap as an upper
bound combined with the stored partition cap at claim. Timing validation remains
structural and unchanged; cap changes never rewrite existing handoff deadlines.

<a id="decision-0019"></a>
## 0019 — Claim and started-attempt boundary

Status: Accepted for the Milestone 1 contract revision. Superseded by: none.

<a id="decision-0019-context"></a>
### Context

The accepted [provider rate policy](#decision-0014)
and [bounded handoff policy](#decision-0017) make
claim and attempt start separate durable transactions. A claim reserves a
provider permit but does not charge rate slots or increment the attempt count.
The original `ClaimedJob` contract included `attempt_count` and was passed
straight to `JobHandler`, leaving its prestart versus post-start meaning
ambiguous. The public contract was corrected before a claim repository or
worker existed.

<a id="decision-0019-decision"></a>
### Decision

- `ClaimedJob` represents only a fenced, unstarted job lease. It exposes the
  handoff deadline and `previous_attempts`: attempts already durably started
  before this claim, including uncertain attempts. The first claim has zero.
  A claim or prestart decline does not increment that count.
- `StartedAttempt` is the handler input after a successful fenced
  attempt-start commit. Its positive `attempt_number` is
  `previous_attempts + 1`; values above a PostgreSQL `INTEGER` or overflow
  are rejected. It retains the claim's job, worker, and lease context for the
  handler without implying that the external provider has already been called.
- `JobHandler::execute` accepts `StartedAttempt`, not `ClaimedJob`. The
  [attempt-start repository](postgres.md#decision-0029) verifies the current
  token, mode, deadline, policy, and both rate scopes, then atomically records
  the marker and increments the durable count. Only after commit may the
  worker pass this handler input and call the provider outside the
  transaction. A public pure constructor cannot itself prove or perform
  that durable commit.
- A failed prestart handoff never creates `StartedAttempt`. Once attempt start
  commits, a worker failure before the network call is uncertain: the attempt
  and rate slots are not refunded. Completion and retry decisions still
  require fenced repository transitions.

<a id="decision-0019-consequences-and-verification"></a>
### Consequences and verification

This revises the unreleased Rust public API and amends the original
[handler boundary](#decision-0007); adapters using the
scaffold must update their handler signature. The contract tests cover first
attempt, later attempt, count overflow, and consumer-facing handler
composition. The [attempt-start adapter](postgres.md#decision-0029) now
constructs handler input after a database commit, with PostgreSQL tests for
rate contention and duplicate markers. The [single-claim runtime worker](runtime.md#decision-0044)
now tests handler ordering and timeout; continuous worker polling and broader
crash tests remain Milestone 4 work.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0020"></a>
## 0020 — Pure strict-WDRR credit decisions

Status: Accepted for the Milestone 3 policy slice; durable claims remain open.
Superseded by: none.

<a id="decision-0020-context"></a>
### Context

The accepted [work-conserving policy](#decision-0013)
requires bounded WDRR credit, one quantum per eligible visit, progress past
blocked users, and a persistent cursor/visit phase. The
[handoff policy](#decision-0017) additionally
requires bounded refund when a claim never reaches attempt start. These rules
need deterministic tests before the PostgreSQL claim transaction is built.

<a id="decision-0020-decision"></a>
### Decision

- The core exposes a pure, queue-local `WdrCredit` transition. It stores only
  the bounded deficit and whether the current cursor visit has received its
  quantum. `visit` distinguishes empty, blocked, underfunded, and affordable
  FIFO heads. An empty queue resets credit; a blocked queue gains none.
- A ready visit validates the current cost and weight, adds one capped quantum
  only if not already funded, and reports whether the FIFO head is affordable.
  `Affordable` is **not** permission to lease a job or start a call. Provider
  and user rate, concurrency, mode, deadline, FIFO-head identity, and current
  coordinator fence remain authoritative PostgreSQL checks.
- `commit_claim` spends head cost only after those checks in the same fenced
  claim transaction. It may retain the cursor when bounded residual credit
  covers a provisionally ready following FIFO head. The next opportunity
  rechecks that head; if the prior head is still leased, the queue is blocked
  and the cursor advances without a new quantum. Moving the cursor clears the
  visit phase but preserves residual deficit.
- `refund_unstarted` restores only the original claim cost up to the current
  deficit cap and returns any truncated amount for audit. The caller must
  fence and perform it exactly once, preserving cursor and visit phase. An
  older claimed cost remains refundable if the maximum *new* job cost was
  lowered. Restoring persisted credit above a lowered cap is rejected until
  an explicit, audited policy adjustment has capped it.
- The reference ring driver is deliberately in `tests/`. It uses a full small
  in-memory ring to prove sequences and scan-budget continuation; it is not
  the production hot path. A future coordinator must fetch bounded active
  queue rows, persist cursor, visit phase, credit, job lease, and provider
  reservation atomically, and continue scanning after budget exhaustion.

<a id="decision-0020-consequences-and-remaining-work"></a>
### Consequences and remaining work

Deterministic tests cover equal and mixed costs, weighted claim order,
blocked-user isolation, a still-leased retained head, underfunded visits,
bounded deficits across a small weight/cost matrix, and prestart refund.
They do not prove FIFO storage, lease fencing, transaction atomicity, global
rate ceilings, throughput, or crash recovery. No PostgreSQL schema,
coordinator, claim transaction, or worker is implemented by this slice.
Milestone 0 still needs operational scan-budget and service targets.

See the [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).
