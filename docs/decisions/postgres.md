# PostgreSQL admission and dispatch

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0021 — PostgreSQL admission schema and transaction](#decision-0021)
- [0022 — Read-only partition and user-queue inspection](#decision-0022)
- [0024 — Create-only partition policy provisioning](#decision-0024)
- [0025 — Audited global capacity provisioning](#decision-0025)
- [0026 — PostgreSQL partition coordinator lease](#decision-0026)
- [0027 — Fenced PostgreSQL ring preparation](#decision-0027)
- [0028 — Fenced PostgreSQL claim](#decision-0028)
- [0029 — Fenced PostgreSQL attempt start](#decision-0029)
- [0030 — Prompt prestart decline](#decision-0030)
- [0031 — Expired unstarted handoff recovery](#decision-0031)
- [0032 — Bounded post-start lease renewal](#decision-0032)
- [0063 — Due retry resumption through fenced claims](#decision-0063)
- [0112 — Provider and user queue display aliases](#decision-0112)
- [0115 — Bounded turns and deadline-aware dispatch](#decision-0115)

<a id="decision-0021"></a>
## 0021 — PostgreSQL admission schema and transaction

Status: Accepted Milestone 2 implementation slice. Superseded by: none.
Payload comparison after scrubbing amended by [0084](lifecycle.md#decision-0084).

<a id="decision-0021-context"></a>
### Context

The [active design](../0002-wdrr-scheduler-design.md) described logical tables and
an idempotent admission transaction, but the repository had no durable state.
A concrete schema is needed before claims and lifecycle transitions can be
implemented and tested.

<a id="decision-0021-decision"></a>
### Decision

- The first migration creates a singleton global pending-capacity table,
  partition policy/state, user queues, scoped user-rate state, jobs, outbox, and
  audit tables. The migration is versioned through SQLx. The database does not
  create policy rows or choose operational values: an operator must provision
  the global capacity row and each partition before admitting jobs.
  The initial DDL tolerates reapplication to an unchanged schema; SQLx still
  validates the version and checksum of an applied migration.
- A `job_id` is globally unique for its retention lifetime. Immutable
  admission input is compared on retry before checking current capacity,
  policy, or deadline. A different input under the same ID conflicts. A
  retained terminal job also answers an identical retry as already present.
- Every new admission locks the singleton global-capacity row, then its
  partition and user queue, in that order. It rechecks the job ID after taking
  the global lock, validates current partition mode, cost, inline size and
  PostgreSQL server-time deadline, then inserts the job and advances the FIFO
  sequence, head and exact counters in one transaction. A transaction with an
  uncertain commit returns `Unavailable`; the caller resolves it by retrying
  the same job ID.
- Each new queue takes the partition's configured default weight and joins
  the ring at the tail via a monotonically allocated ring position. Admission
  does not assign scheduling credit, reserve provider capacity, or authorize
  an external attempt. Partition and user pending quotas are explicit and
  checked along with the global quota.
- The timestamp stored for a job is normalized to PostgreSQL microsecond
  precision before both insert and retry comparison. Deadlines outside the
  supported timestamp range are rejected. Payload bytes and references are
  compared directly, so an equal hash cannot masquerade as an identical job.

<a id="decision-0021-consequences-and-remaining-work"></a>
### Consequences and remaining work

The singleton capacity lock serializes admission globally. This is a simple
correctness boundary for job-ID uniqueness and exact global quota; claim and
attempt-start paths will use partition-local locks and do not inherit that
admission bottleneck. Representative admission throughput and query plans
still need Milestone 2 measurement. Create-only partition policy provisioning
is now covered by [decision 0024](#decision-0024).
Global-capacity provisioning is covered by
[decision 0025](#decision-0025). Policy mutation,
tracing, user-policy checks, and retention behavior remain open. The schema
reserves fields for claims, leases, rates, and lifecycle transitions, but those
paths are not implemented by this slice.

See the [milestone plan](../0003-implementation-plan.md) and
[admission boundary](contracts.md#decision-0011).

<a id="decision-0022"></a>
## 0022 — Read-only partition and user-queue inspection

Status: Accepted Milestone 2 implementation slice; extended by [0061](operations.md#decision-0061).

[0069](operations.md#decision-0069) extends inspection with partition
health and bounded active-queue pages, including held queues.

<a id="decision-0022-context"></a>
### Context

The [active design](../0002-wdrr-scheduler-design.md) calls for durable partition
summaries and user-queue inspection. Admission now writes the underlying
PostgreSQL state, but the crate had no supported way to read it without raw
SQL. Inspection needs a bounded surface before an administrative API exists.

<a id="decision-0022-decision"></a>
### Decision

- The core exposes an object-safe, read-only `InspectionRepository` port.
  `PostgresInspectionRepository` reads authoritative PostgreSQL rows without
  taking row locks or mutating state. It does not use Redis or an in-memory
  projection.
- Partition listing uses stable `(namespace, tenant, provider)` keyset
  continuation with a validated limit of 1–100. Each statement sees one
  PostgreSQL snapshot. Multiple pages are not a frozen snapshot, so concurrent
  policy changes or admissions may change later pages.
- A partition summary exposes mode, user-rate scope, pending quota use,
  concurrency reservations, and coordinator fence/expiry. A direct user-queue
  lookup exposes weight, bounded credit, ring position, hold, pending count,
  and the stored FIFO head's ID, state, cost, readiness, and deadline. It does
  not return payload bytes, payload references, or original-user identity.
- A queue with pending work but no matching head job, or with a terminal head,
  returns a sanitized `InconsistentState` result. Storage errors return a
  sanitized `Unavailable` result. Inspection reports committed state; it does
  not repair it or decide claim eligibility.

<a id="decision-0022-consequences-and-remaining-work"></a>
### Consequences and remaining work

The port supports diagnostic reads without granting mutation capability.
[Job and delivery inspection](operations.md#decision-0061) now adds
separate point and bounded-history ports on the same PostgreSQL adapter. An
authenticated management API and its authorization policy remain Milestone 5
work. Milestone 2 still needs explicit policy provisioning, additional
admission validation, and representative query-plan measurements. A future
claim engine must maintain the head and counters atomically and verify them
under its own locks; inspection is not a claim precondition.

See the [admission schema decision](#decision-0021) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0024"></a>
## 0024 — Create-only partition policy provisioning

Status: Accepted Milestone 2 implementation slice. Superseded by: none.

<a id="decision-0024-context"></a>
### Context

The admission adapter requires a partition policy row, but previously only
tests and operators could create one with raw SQL. The initial schema already
contains its policy fields and an audit table. Milestone 0 has not selected
deployment-wide numeric defaults, so the adapter must require explicit values.

<a id="decision-0024-decision"></a>
### Decision

- `PostgresPartitionProvisioner` creates an initial partition policy from a
  validated `PartitionProvision`. The caller supplies the partition key,
  default weight, WDRR bounds, user-rate scope and interval, provider interval
  and concurrency, inline payload limit, quotas, and unstarted capacity.
  Values must fit their PostgreSQL columns and preserve the schema's
  cross-field bounds. No policy or capacity defaults are chosen.
- The operation is create-only. It inserts the row and an audit record in one
  transaction. The actor is a nonempty, bounded caller-supplied identifier;
  the eventual authenticated administrative boundary must establish that
  identity before calling this adapter.
- A retry under the same key and identical initial policy returns
  `AlreadyPresent` without changing runtime state or adding another audit
  record. A different policy under that key returns `ConflictingPartition`.
  Existing mode, counters, coordinator state, and queue state are never reset.
  Concurrent first calls resolve to one creation and matching retries.
- This does not provision the singleton global capacity row or update an
  existing policy. [Decision 0025](#decision-0025)
  provides a separately audited global setup operation. Policy mutations and
  authenticated administration remain later work.

<a id="decision-0024-consequences"></a>
### Consequences

Applications can provision an initial partition without embedding schema SQL.
An uncertain commit can be resolved by retrying the same policy: a matching
row confirms creation, while a conflict requires operator review. The audit
record covers successful creation; a no-op retry is not a new mutation.

See the [admission schema decision](#decision-0021),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0025"></a>
## 0025 — Audited global capacity provisioning

Status: Accepted Milestone 2 implementation slice. Superseded by: none.

<a id="decision-0025-context"></a>
### Context

Admission requires a singleton global pending-capacity row. The partition
provisioner added by [decision 0024](#decision-0024)
does not create it, and the existing audit table requires a partition key.
Global setup therefore still required raw SQL without a suitable audit scope.

<a id="decision-0025-decision"></a>
### Decision

- A new forward SQLx migration adds an explicit `scope` to `scheduler_audit`.
  Existing rows receive `partition`; a check constraint requires either a
  complete partition key or a `global` scope with no partition key. The
  migration preserves existing audit rows and tolerates reapplication to the
  same schema.
- `GlobalCapacityProvision` validates an explicit positive limit that fits a
  PostgreSQL `BIGINT`. The adapter chooses no capacity default.
- `PostgresCapacityProvisioner` creates the singleton capacity row and one
  `global` audit entry in the same transaction. A matching retry returns
  `AlreadyPresent` without changing `pending_count` or adding another audit
  entry. A different limit returns `ConflictingCapacity`; it does not update
  the row. Concurrent first calls yield one creation.
- The caller supplies a bounded actor identifier. Authentication and
  authorization belong at the future administrative boundary. Changing an
  existing capacity limit is a separate audited policy mutation and is not
  implemented by this create-only operation.

<a id="decision-0025-consequences"></a>
### Consequences

Applications can bootstrap both required admission policy rows through
validated PostgreSQL adapters. Admission still rejects missing configuration.
An uncertain creation result can be resolved by retrying the same limit.
Neither provisioner alters existing scheduler counters or runtime state.

See the [admission schema decision](#decision-0021),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0026"></a>
## 0026 — PostgreSQL partition coordinator lease

Status: Accepted Milestone 3 implementation slice. Superseded by: none.

<a id="decision-0026-context"></a>
### Context

The strict claim engine needs one current coordinator per partition. The
schema already reserves owner, expiry, and fence columns, but no operation
could acquire or renew them. A claim must later verify all three under the
partition row lock.

<a id="decision-0026-decision"></a>
### Decision

- A typed `CoordinatorId` identifies an ephemeral coordinator instance.
  `CoordinatorRepository` acquires and renews a lease for a partition and
  returns the committed fence and deadline. An absent partition or a live
  competing owner returns `None`.
- PostgreSQL locks the partition row and reads server time after the lock is
  held. A live same-owner acquisition extends its deadline without changing
  the fence. Renewal requires the current owner, fence, and unexpired lease.
  The update rechecks expiry so a pause between the read and write cannot
  revive an expired lease.
- An expired lease always requires a new fence generation, even if the same
  owner ID reacquires it. Fence overflow fails explicitly. Duration must be
  positive, representable in microseconds, and an exact microsecond value.
  The adapter does not choose an operational duration.
- A successful response follows the database commit. An unavailable response
  can have an uncertain commit; the same owner may reacquire to inspect its
  current generation. A stale caller may not infer claim authority from an
  earlier successful lease response.

<a id="decision-0026-consequences-and-remaining-work"></a>
### Consequences and remaining work

Concurrent acquisition and takeover tests cover one live owner, renewal,
stale owner/fence rejection, same-owner expiry, and fence exhaustion. This
slice does not implement claim transactions, bounded ring traversal, or a
coordinator process. Every claim must lock and recheck owner, fence, and
expiry before changing scheduler state. Milestone 0 still needs operational
lease duration and renewal cadence.

See the [active design](../0002-wdrr-scheduler-design.md),
[fence value contract](contracts.md#decision-0006), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0027"></a>
## 0027 — Fenced PostgreSQL ring preparation

Status: Accepted Milestone 3 implementation slice. Superseded by: none.

<a id="decision-0027-context"></a>
### Context

The coordinator lease exists, but the database has no durable WDRR walk. The
synthetic sparse query-plan baseline showed that a global ring-position
uniqueness index could draw a candidate lookup across inactive users. A claim
also needs handoff timing, capacity reservation, rate revalidation, and a job
lease; those transitions are implemented separately in
[decision 0028](#decision-0028).

<a id="decision-0027-decision"></a>
### Decision

- `RingPreparationRepository` performs a bounded, fenced visit using a
  caller-supplied positive `NonZeroU16` scan budget. It locks the partition
  with `FOR UPDATE SKIP LOCKED`, checks owner, fence, expiry, and active mode,
  and reads PostgreSQL time after the lock. The final partition update
  rechecks the same lease, so expiry during the walk rolls back all visits.
- The persisted cursor names the next active queue to inspect. A candidate
  retains that cursor and its funded visit; a blocked or underfunded head
  clears the visit phase and advances the cursor. A wrap increments the
  partition turn. A stale cursor is skipped, and a departed queue's funded
  phase is cleared. The pure `WdrCredit` transitions own quantum and cap
  decisions.
- The scan checks the current FIFO head, deadline, ready time, cancellation,
  and existing scoped user-rate deadline before granting credit. The rate
  read and candidate are provisional; the separate claim transaction locks
  and revalidate the rate row, queue, and job before debiting cost or
  reserving capacity. `Candidate` is not a lease or call authorization.
  Exhausting the budget returns `Continue`; it never reports the partition
  idle solely because a bounded pass ended.
- Ring-position uniqueness is scoped to `(namespace, tenant, provider)` in
  a forward migration. The existing partial `scheduler_active_ring` index
  remains the active lookup path. A synthetic PostgreSQL 18.4 rerun selected
  that index for both sparse and dense candidate lookups, without filtering
  inactive rows. The old and new plans are retained for comparison.

<a id="decision-0027-consequences-and-remaining-work"></a>
### Consequences and remaining work

PostgreSQL tests cover bounded continuation, blocked-user isolation, persisted
credit and cursor state, stale coordinator rejection, lock contention, a
lease expiring during a visit, scoped user-rate delay, and rollback on a
missing FIFO head. No job cost is debited, provider capacity reserved, rate
slot charged, or job lease created by this preparation slice. The
[claim transaction](#decision-0028) consumes the prepared cursor
and credit under the same fence. PostgreSQL 17 and representative workload plans
remain CI and load-profile verification work.

See the [active design](../0002-wdrr-scheduler-design.md),
[pure WDRR decisions](contracts.md#decision-0020),
[coordinator lease](#decision-0026), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0028"></a>
## 0028 — Fenced PostgreSQL claim

Status: Accepted Milestone 3 implementation slice. Superseded by: none.
Drain-mode eligibility is extended by [0067](operations.md#decision-0067);
caller/stored cap comparison is amended by [0068](operations.md#decision-0068).

<a id="decision-0028-context"></a>
### Context

The [ring preparation walk](#decision-0027) persists a funded
visit and returns a provisional FIFO head. A separate transaction must confirm
that head still qualifies and reserve a short worker handoff under the current
coordinator fence. Claim must not mark an external attempt as started or charge
start-rate slots.

<a id="decision-0028-decision"></a>
### Decision

- `ClaimRepository` accepts the partition, current coordinator owner and
  fence, prepared head, ready worker identity, a caller-generated unique lease
  token, and validated timing and handoff limits. `ClaimedJob` is returned only
  after commit. A duplicate lease token is rejected by a unique partial index.
- PostgreSQL locks the partition with `FOR UPDATE SKIP LOCKED`, then the
  existing scoped user-rate row, queue, and FIFO head in that order. It checks
  active mode, owner, fence, lease expiry, concurrency, unstarted count,
  prospective provider and user-rate deadlines, the cursor and funded visit,
  head identity, readiness, cancellation, business deadline, cost, and bounded
  WDRR credit. A missing rate row has no prior start deadline; attempt start
  will create or lock it before charging the slot.
- The transaction debits cost, saves bounded credit and cursor movement,
  increments in-flight and unstarted reservations, and stores a job lease
  owner, token, claim time, lease expiry, and nonrenewable handoff expiry. The
  job deadline caps lease expiry. New claims also store the maximum lease
  deadline for [renewal](#decision-0032). The final writes
  recheck the job deadline and coordinator fence. Any rejection rolls back
  every earlier write.
- Claim uses database time and never updates `previous_attempts`, provider
  or user start-rate deadlines, pending counts, or the outbox. A worker must
  durably mark attempt start before any external call.

<a id="decision-0028-consequences-and-remaining-work"></a>
### Consequences and remaining work

The PostgreSQL integration test covers concurrent contenders, capacity and
rate rejection, duplicate tokens, stale coordinator takeover, atomic counters,
and unchanged attempt/rate state. The schema migration is replayable and
retains existing rows. Attempt start and prestart decline/refund are implemented
in later slices, as is expired unstarted handoff recovery. Post-start lease
recovery, other lifecycle outcomes, and worker execution remain
unimplemented. [Successful completion](lifecycle.md#decision-0033)
is implemented separately. The [attempt-start adapter](#decision-0029)
records the marker and rate slots. A claim alone is not an executable
workflow. The caller must hand claims only to a ready worker
and generate globally unique tokens. PostgreSQL 17 and representative load
plans remain separate verification work.

See the [active design](../0002-wdrr-scheduler-design.md),
[handoff policy](contracts.md#decision-0017), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0029"></a>
## 0029 — Fenced PostgreSQL attempt start

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0029-context"></a>
### Context

The [claim transaction](#decision-0028) creates an unstarted
lease and reserves in-flight capacity without charging rate slots. A worker
needs one durable marker that authorizes a provider call only after the
current lease, FIFO head, policy, deadline, and both rate slots have been
checked under locks. The worker and post-start recovery paths are still open;
prompt decline and expired unstarted recovery are implemented in
[decisions 0030](#decision-0030) and
[0031](#decision-0031).

<a id="decision-0029-decision"></a>
### Decision

- Each new claim stores a positive request-plus-margin start budget, the
  selected user-rate scope, and its policy version. A forward migration adds
  those fields and a nullable per-lease attempt marker. Older pending rows
  remain valid; a lease lacking the new budget cannot start.
- `AttemptStartRepository::start` locks the partition, creates or locks the
  scoped user-rate row, then locks the user queue and job. It validates the
  job token and worker, stored job input, FIFO head, active mode, hold,
  cancellation, current policy version and interval, handoff deadline,
  business deadline, and remaining lease budget using PostgreSQL time. A
  changed policy or occupied slot returns a blocked result without committing
  any mutation.
- A successful transaction records `attempt_started_at`, increments
  `previous_attempts`, decrements only `unstarted`, and advances provider and
  scoped-user next-allowed timestamps from no earlier than the marker and
  post-write database time, with their configured intervals. `in_flight`
  stays reserved. It constructs `StartedAttempt` only after commit. A retry
  of the same token after a committed marker returns `AlreadyStarted` and
  cannot authorize another provider call; an uncertain commit must be
  resolved by readback or recovery.
- A blocked result leaves the unstarted lease intact for the future fenced
  decline or handoff reaper. The adapter does not call the external provider.

<a id="decision-0029-consequences-and-remaining-work"></a>
### Consequences and remaining work

PostgreSQL tests cover a successful marker, duplicate and forged-token
rejection, provider and shared tenant-user rate conflicts, concurrent
cross-provider starts, policy changes, pause, and rollback when a delayed
marker crosses the handoff deadline. Migration replay preserves pending
rows. Prompt decline/refund and handoff expiry recovery are implemented
separately. Post-start renewal is implemented in
[decision 0032](#decision-0032). Successful completion is
implemented in [decision 0033](lifecycle.md#decision-0033). The worker
loop and other outcomes remain open. Until those paths exist, the repository
has an attempt-start adapter but no executable worker
workflow.

See the [active design](../0002-wdrr-scheduler-design.md),
[rate policy](contracts.md#decision-0014),
[bounded handoff](contracts.md#decision-0017), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0030"></a>
## 0030 — Prompt prestart decline

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0030-context"></a>
### Context

The [claim adapter](#decision-0028) reserves provider capacity
before the [attempt-start marker](#decision-0029). A blocked
worker needs to return its unstarted lease promptly rather than hold capacity
until expiry.

<a id="decision-0030-decision"></a>
### Decision

- `DeclineRepository::decline` accepts the current `ClaimedJob` and locks the
  partition, user queue, and job in that order. It requires the current job
  token and worker, a leased FIFO head, and no committed attempt marker.
- One transaction returns the job to pending, invalidates its lease token,
  releases both capacity counts, refunds the debited cost under the current
  `max_deficit`, increments its transition version, and writes an audit entry
  with any truncated credit. It preserves the ring cursor and funded-visit
  phase. A repeat or late worker gets `StaleLease`; a marked attempt gets
  `AlreadyStarted` and cannot be refunded.
- Provider and scoped-user rate slots remain unchanged. Their persisted
  next-allowed timestamps remain the authoritative eligibility hints; ring
  preparation rechecks the scoped-user slot, and the provider slot remains
  partition-wide. No artificial job deadline is introduced.

<a id="decision-0030-consequences-and-remaining-work"></a>
### Consequences and remaining work

The adapter is callable by a future worker when attempt start is blocked.
Handoff expiry recovery is implemented in [decision 0031](#decision-0031).
Terminal cancellation and business expiry are separate transitions. The
adapter does not start provider calls or implement
a worker loop. PostgreSQL tests verify once-only release, no rate charge,
credit refund, and refusal after a marker.

See the [bounded handoff policy](contracts.md#decision-0017)
and [active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0031"></a>
## 0031 — Expired unstarted handoff recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0031-context"></a>
### Context

A worker may disappear after [claim](#decision-0028) but before
[attempt start](#decision-0029). Its unstarted reservation cannot
remain until the longer job lease expires. [Decision 0017](contracts.md#decision-0017)
requires recovery at the nonrenewable handoff deadline.

<a id="decision-0031-decision"></a>
### Decision

- `HandoffRecoveryRepository::recover_expired` scans at most a caller-supplied
  positive number of expired, unstarted leases in handoff-deadline order.
  Discovery is a read-only candidate lookup backed by a partial index.
- Each candidate uses the same release transaction as prompt decline. It
  locks the partition, user queue, and job in that order, then rechecks the
  token, absence of an attempt marker, and handoff deadline using PostgreSQL
  time. It returns the FIFO head to pending, invalidates the token, releases
  both reservations once, refunds bounded WDRR credit, and records any
  truncation in the audit trail. Concurrent reapers or a late worker cannot
  repeat the release or start a provider call with the old token.
- The scan excludes cancellation requests and elapsed business deadlines.
  Those jobs require terminal lifecycle transitions that will update FIFO,
  quotas, audit, and outbox together. This slice does not process them.
  Started attempts also require separate lease recovery because their
  external result is uncertain and their rate slots cannot be refunded.

<a id="decision-0031-consequences-and-remaining-work"></a>
### Consequences and remaining work

This adapter can be polled by a future worker or recovery loop. It does not
schedule itself. A batch can contain fewer recovered jobs than scanned rows
when another actor wins a race; the next poll resumes from current database
state. PostgreSQL tests cover bounded scans, concurrent reapers, late-worker
fencing, and refusal to recover started attempts. Terminal and post-start
recovery remain open.

See the [active design](../0002-wdrr-scheduler-design.md) and
[prestart decline](#decision-0030).

<a id="decision-0032"></a>
## 0032 — Bounded post-start lease renewal

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0032-context"></a>
### Context

The [claim transaction](#decision-0028) creates an initial job
lease. After [attempt start](#decision-0029), a worker may need
to keep that lease while an external call runs. The maximum lifetime must
remain measured from the original claim, even if a worker renews repeatedly.

<a id="decision-0032-decision"></a>
### Decision

- New claims persist `max_lease_expires_at`, calculated from PostgreSQL claim
  time and the validated `ExecutionTiming` maximum, capped by the business
  deadline. A forward migration adds the nullable field and a constraint;
  older leases without this field cannot be renewed.
- `LeaseRenewalRepository::renew` requires a positive, representable duration
  and the current worker, token, leased job, committed attempt marker, and
  attempt number. It uses PostgreSQL time and refuses an already expired job
  lease or business deadline. An unstarted claim is not renewable.
- The next expiry is `min(database_now + duration, max_lease_expires_at,
  business_deadline)`. An early or repeated request that cannot extend the
  current expiry returns `Unchanged`. Renewal does not release provider
  capacity, modify rate slots, increment the attempt count, or extend the
  handoff deadline. A final database-time check rolls back an update that
  becomes expired during the transaction.
- `StartedAttempt` keeps the initial claim snapshot. A worker tracks the
  updated expiry returned by renewal without treating that snapshot as the
  current database deadline.

<a id="decision-0032-consequences-and-remaining-work"></a>
### Consequences and remaining work

PostgreSQL tests cover unstarted and forged attempts, extension to the
persisted cap, repeated renewal, expired leases, and unchanged capacity.
The future worker must choose a renewal cadence and enforce its provider
handler timeout. Completion, retry, post-start lease recovery, and terminal
transitions remain separate.

See the [execution timing contract](contracts.md#decision-0010),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0063"></a>
## 0063 — Due retry resumption through fenced claims

Status: Accepted correctness fix.

<a id="decision-0063-context"></a>
### Context

Live worker retry and started-lease recovery persist `retry_wait` with a future
`ready_at`, release the lease, and retain the FIFO head. The active design makes
that head eligible again once its delay has elapsed. Ring preparation and claim
previously accepted only `pending`, and no automatic promotion path existed.
The old ring fixture manually changed retry state to resume its head, masking
this gap in continuous execution.

<a id="decision-0063-decision"></a>
### Decision

Treat `pending` and `retry_wait` identically for head readiness after PostgreSQL
time reaches `ready_at`. Preparation still refuses holds, cancellation requests,
elapsed business deadlines, and leased heads. The fenced claim transaction
rechecks state and readiness under normal locks and changes a due retry directly
to `leased` with its normal WDRR debit, reservation, and transition version.
Its final SQL predicate also permits only those two due unleased states.

No separate promotion transaction is introduced. Existing attempt count, pending
quota, FIFO position, rate slots, and retry event policy remain intact. A fresh
lease token fences the new handoff; attempt start charges the next attempt and
both rate slots only after its existing checks. A delay moved into the future
after preparation makes the candidate stale. An old worker cannot start using
the previous lease.

<a id="decision-0063-consequences"></a>
### Consequences

Due live and recovered retries can resume in continuous dispatch without manual
SQL promotion. Future retries remain blocked and other users can still progress.
This corrects implementation against the existing readiness contract; it adds
no retry-delay defaults, failure classification, or exactly-once execution claim.

Related: [worker retry](lifecycle.md#decision-0042),
[started-lease recovery](lifecycle.md#decision-0037),
[fenced claim](#decision-0028), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0112"></a>
## 0112 — Provider and user queue display aliases

Applications may attach a display alias to a provider partition or individual
effective-user queue in PostgreSQL. Aliases accept 1 to 255 UTF-8 bytes and no
NUL bytes. The forward migration makes the columns nullable for existing rows.
Multiple targets can share the same alias.

- `PartitionProvision::with_display_alias` sets the initial provider alias.
  A supplied alias is checked on a provisioning repeat. An unset alias leaves
  existing metadata alone.
- `PostgresAdmissionRepository::admit_with_user_alias` sets the initial alias
  when it creates the queue. Job idempotency compares the same immutable job
  fields as ordinary admission. Aliases belong to the queue across jobs.
- `PostgresDisplayAliasRepository` sets, changes, or clears either alias on
  an existing exact target. A change and its actor audit commit together. A
  missing target or a repeated desired value produces no audit.
- PostgreSQL partition and queue inspection surface the alias beside its
  identifier. `InspectionPage::with_provider_match` and
  `ActiveQueuePage::with_user_match` match exact IDs or aliases and use the
  existing cursors. The active-queue HTTP read accepts `user_match` within its
  authorized partition. Use canonical IDs for exact-resource requests.
- The console reads aliases from inspection. Cache projections retain optional
  aliases and key filtered pages by the filter. Existing cached payloads can
  omit aliases and expire on their normal schedule.

Acceptance covers migration replay, optional values, alias collisions and
pagination, admission retries, audited rename and clear, audit rollback,
inspection, and preservation of queue state.

<a id="decision-0115"></a>
## 0115 — Bounded turns and deadline-aware dispatch

Accepted. Amends [0027](#decision-0027) and [0028](#decision-0028).

The coordinator snapshots the highest active position as the inclusive end
of a turn. Preparation and claim share this persisted boundary across bounded
batches and coordinator takeover. On wrap, advance the turn and snapshot a new
tail. Empty queues returning to service receive a new position. This prevents
a stream of arrivals from indefinitely extending a turn.

Preparation requires the same timing and handoff inputs as claim. An eligible
head must have strictly more time left than the rounded handoff, handler and
safety budgets combined. A user slot lost before claim requires bounded
continuation. Only a provider slot blocks the entire lane.

Acceptance requires progress under continuous admissions and shared-rate
races, retained credit across terminal FIFO gaps, one pass over blocked
queues, immediate rollback on fence loss and no start authorization when
either rate write consumes the remaining budget.
