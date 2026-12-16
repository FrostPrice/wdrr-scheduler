# Inspection and operational controls

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0052 — Bounded user-queue reconciliation](#decision-0052)
- [0053 — Scoped FIFO head repair](#decision-0053)
- [0055 — Bounded partition counter reconciliation](#decision-0055)
- [0056 — Bounded global capacity reconciliation](#decision-0056)
- [0057 — Audited scoped counter repair](#decision-0057)
- [0058 — Atomic user-queue repair](#decision-0058)
- [0060 — Audited partition pause and queue weight controls](#decision-0060)
- [0061 — Job and delivery inspection](#decision-0061)
- [0062 — Bounded outbox backlog diagnostics](#decision-0062)
- [0064 — Queue dispatch diagnostic snapshots](#decision-0064)
- [0065 — Audited provider start-rate updates](#decision-0065)
- [0067 — Partition operational controls](#decision-0067)
- [0068 — Audited unstarted capacity control](#decision-0068)
- [0069 — Partition operational diagnostics](#decision-0069)
- [0070 — Audited retry wake](#decision-0070)
- [0079 — Bounded partition eligibility diagnostics and recovery guidance](#decision-0079)
- [0102 — Shared user-rate controls](#decision-0102)
- [0117 — Outbox health by dispatch eligibility](#decision-0117)

<a id="decision-0052"></a>
## 0052 — Bounded user-queue reconciliation

Status: Accepted implementation slice.

<a id="decision-0052-context"></a>
### Context

FIFO head and pending count are denormalized into each user-queue row. Durable
transitions maintain them transactionally, but operators need a supported way
to detect drift after an outage or a faulty transition. Existing inspection
reads the stored head; it does not compare that head or count with active jobs.
A whole-table scan in the claim path would add unbounded work to scheduling.

<a id="decision-0052-decision"></a>
### Decision

The core exposes a read-only `ReconciliationRepository` that checks one named
user FIFO in one partition. The caller supplies a validated budget of 1–1000
active jobs. The PostgreSQL adapter uses one statement and one snapshot to
read the stored queue head and pending count alongside at most budget plus one
active job sequences ordered by FIFO. The existing active FIFO index serves
this lookup. No row locks, cache state, or writes are involved.

The result exposes stored and observed head sequences, stored pending count,
the number of active rows examined, and whether the count is exact. If the
extra row is observed, the count is marked incomplete; callers cannot mistake
that for a consistent queue. A head mismatch can still be reported from the
bounded sample. An absent queue returns `None`. Storage errors and invalid
persisted values return sanitized errors.

<a id="decision-0052-consequences"></a>
### Consequences

Operators can detect queue-local head and pending-count drift without raw SQL
or a full queue scan. A result is a snapshot observation, not a claim guard or
repair authorization. Partition and global counter verification, a bounded
multi-queue runner, and audited scoped repair commands remain separate work.
No management API or background reconciliation process is added by this slice.

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[read-only inspection](postgres.md#decision-0022).

<a id="decision-0053"></a>
## 0053 — Scoped FIFO head repair

Status: Accepted implementation slice.

<a id="decision-0053-context"></a>
### Context

A stale stored FIFO head can keep a user queue from progressing. The bounded
read-only reconciliation check detects this drift but does not repair it.
Changing a head without verifying the active jobs and queue count could skip
work or conceal a wider counter error.

<a id="decision-0053-decision"></a>
### Decision

An application-authorized `HeadRepairCommand` identifies one partition and
effective user, an actor, a reason, and an active-job verification budget.
The PostgreSQL adapter locks the partition and queue in the established order,
then reads at most budget plus one active job sequences. A repair is permitted
only when that sample is complete and its count equals the stored queue
pending count. A count mismatch or incomplete sample returns a refusal with no
mutation. The command rechecks under locks; a prior read-only result is not
accepted as repair authority.

When only the head differs, one transaction updates it to the lowest active
sequence, clears deficit and funded-visit state, and inserts a queue-scoped
audit row with the previous and corrected sequences. A forward migration adds
those optional audit fields and constrains head-repair records to carry both
positive, distinct values. The transaction leaves jobs, pending counters,
leases, and ring position intact.
A repeated command returns `AlreadyCorrect` without another audit row. Audit
failure rolls the change back. No outbox event is emitted for this
administrative repair.

<a id="decision-0053-consequences"></a>
### Consequences

Operators can unblock a queue whose stored head alone drifted, while refusing
wider inconsistencies. The application must authorize the command; no
management API is bundled. Counter repair, partition/global reconciliation,
and a background runner remain separate work. Raw job state and quota changes
are not part of this command.

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[bounded reconciliation](#decision-0052).

<a id="decision-0055"></a>
## 0055 — Bounded partition counter reconciliation

Status: Accepted implementation slice.

<a id="decision-0055-context"></a>
### Context

The [queue reconciliation check](#decision-0052) compares
one FIFO's stored head and pending count with its active jobs. Partition rows
also hold pending, in-flight, and unstarted counters, but the existing check
cannot detect drift in those values. Scanning every job during a scheduling
transaction would add unbounded work to the claim path.

<a id="decision-0055-decision"></a>
### Decision

The core exposes a read-only `PartitionReconciliationRepository` for one named
partition. It reuses the validated 1–1000 job budget. The PostgreSQL adapter
reads the partition row and at most one more active job than the budget in a
single statement snapshot. It counts active jobs in `pending`, `leased`, or
`retry_wait`, leased jobs for in-flight capacity, and leased jobs without an
attempt marker for unstarted capacity. The active FIFO index supplies the
ordered partition sample. The check does not lock rows or update counters.

The report returns stored and observed values for all three counters. When
the extra row is present, each comparison is unknown because the sample is
incomplete. An absent partition returns `None`. Invalid persisted values and
storage errors return sanitized errors. A complete snapshot can identify
counter drift, but a later transaction may change the state immediately.

<a id="decision-0055-consequences"></a>
### Consequences

Operators can diagnose one partition's counter drift through a bounded public
port. The result is not repair authorization. Global capacity reconciliation,
counter repair, a multi-partition scan, and a management API remain separate
work.

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[scoped head repair](#decision-0053).

<a id="decision-0056"></a>
## 0056 — Bounded global capacity reconciliation

Status: Accepted implementation slice.

<a id="decision-0056-context"></a>
### Context

The singleton global capacity row tracks pending jobs across all partitions.
The existing partition check cannot detect drift in that counter.

<a id="decision-0056-decision"></a>
### Decision

The core exposes a read-only global capacity reconciliation port using the
existing 1–1000 job budget. The PostgreSQL adapter reads the singleton row and
at most one more active job than the budget in one statement snapshot. A
partial index over active jobs supports the ordered global sample. Active jobs
are `pending`, `leased`, and `retry_wait`. The report compares the stored
pending count with the observed count only when the sample is complete.
An absent capacity row returns `None`. The check takes no locks and changes no
state. It cannot authorize repair; later transactions may change its result.

<a id="decision-0056-consequences"></a>
### Consequences

Operators can diagnose global pending-count drift with bounded job reads.
Global counter repair and a management API remain separate work.

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[partition reconciliation](#decision-0055).

<a id="decision-0057"></a>
## 0057 — Audited scoped counter repair

Status: Accepted implementation slice.

<a id="decision-0057-context"></a>
### Context

Bounded [partition](#decision-0055) and
[global capacity](#decision-0056) checks expose
counter drift but cannot authorize a write. Normal admission and lifecycle
transactions rely on these counters for quotas and reservation accounting.
A correction needs a new exact count while normal writers are excluded.

<a id="decision-0057-decision"></a>
### Decision

The core exposes separate partition-counter and global-capacity repair ports.
The application authorizes the actor before supplying a typed actor, reason,
scope, and existing 1–1000 job budget. Reports from earlier read-only checks
are never accepted as repair input.

Partition repair locks the named partition, then samples at most `limit + 1`
active jobs through the existing partition FIFO index. All normal writers of
partition pending and lease counters take that partition lock. An exact count
corrects pending, in-flight, and unstarted together. Pending includes jobs in
`pending`, `leased`, and `retry_wait`; in-flight includes all leased jobs, and
unstarted includes leased jobs without an attempt marker. Expired leases still
count until a lifecycle transition releases them. Repair changes no jobs,
user queues, WDRR credit, rate slots, coordinator fence, or policy values.

Global repair locks only the singleton capacity row. Admission and terminal
transitions hold that row before changing active pending membership, so the
bounded sample through the global active-job index has a stable total pending
count. Claim, attempt start, and retry can continue because their state changes
do not change active pending membership. Global repair changes only the
singleton pending count and its update timestamp.

Both ports return an explicit refusal for budget exhaustion or exact counts
above current policy limits. Missing scope returns `NotFound`. An already
correct scope returns `AlreadyCorrect` without an audit entry. A correction
and its before/after audit fields commit in one transaction; an audit failure
rolls the correction back. Serialized retries observe the current state and
produce no duplicate audit when counters remain correct. A later distinct
drift is a new correction. Invalid persisted values and storage errors return
sanitized errors.

<a id="decision-0057-consequences"></a>
### Consequences

Operators can repair one partition or global pending capacity without an
unbounded job scan or stale snapshot writes. The verification budget bounds
sampled jobs, but lock waits and index maintenance still depend on workload.
The global command briefly excludes admissions and terminal transitions in
all partitions, so it is an administrative operation rather than a scheduling
path. Refused counts require a separate policy or wider operational decision.
User-queue pending-counter repair, multi-scope repair, quarantine, and a
management API remain separate work. Repairing one scope does not establish
consistency in the other counters or FIFO heads.

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md),
[head repair](#decision-0053), and
[admission schema](postgres.md#decision-0021).

<a id="decision-0058"></a>
## 0058 — Atomic user-queue repair

Status: Accepted implementation slice.

<a id="decision-0058-context"></a>
### Context

The read-only queue check detects head and pending-count drift. The existing
head repair refuses count drift, and partition/global counter repairs do not
correct individual user queues. A head and count can both be wrong, including
a queue incorrectly recorded as empty.

<a id="decision-0058-decision"></a>
### Decision

Expose a separate `QueueRepairRepository` port with a partition, effective
user, authorized actor, reason, and existing 1–1000 verification budget.
The existing head-only port retains its narrower behavior.

Lock the partition then the queue, following normal writer order, and sample
at most budget plus one active jobs ordered by FIFO sequence. Pending, leased,
and retry-wait jobs count, including expired leases awaiting recovery. Refuse
an incomplete sample, an exact count above the partition's per-user pending
limit, or invalid sequence state. Missing scope returns `NotFound`.

An exact recount updates pending count and head together, including transitions
to and from an empty queue. Head changes clear deficit and funded-visit state;
counter-only corrections preserve credit. The sequence allocator, hold, weight,
rate slots, jobs, leases, partition counters, and global counters remain intact.
A no-op returns `AlreadyCorrect` without audit. Serialized repeated commands
observe corrected state. A later independent drift is a new repair.

Record nullable before/after heads and nonnegative before/after pending counts
with actor, reason, and user in the same transaction. A forward migration adds
separate queue-repair audit fields and a constraint requiring complete, changed
values for this action. An audit failure rolls back the repair.

<a id="decision-0058-consequences"></a>
### Consequences

Operators can correct both queue fields without feeding an earlier read-only
snapshot back into a write. The partition lock excludes normal queue writers
while verification and correction run. Work is bounded by sampled jobs; lock
wait duration remains workload dependent. Other scopes require their own checks
and repairs. This command does not establish cross-scope consistency, repair
sequence allocators, quarantine jobs, or provide an authenticated management API.

Related: [head repair](#decision-0053),
[counter repair](#decision-0057),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0060"></a>
## 0060 — Audited partition pause and queue weight controls

Status: Accepted Milestone 5 adapter slice.

<a id="decision-0060-context"></a>
### Context

Queue holds and scoped repairs already provide application-authorized operations.
Partitions also need an audited way to pause dispatch and resume it, and operators
need to change a queue's relative weight without rewriting WDRR credit or FIFO
state. The durable scheduling paths already recheck partition mode and weight.

<a id="decision-0060-decision"></a>
### Decision

Core exposes separate `PartitionPauseRepository` and `QueueWeightRepository`
ports. Commands carry a typed scope, authorized actor, reason, and desired value.
The application supplies authorization before invoking either port. Errors are
sanitized; missing scopes and already requested values have explicit outcomes.
A repeated current value creates no audit row. A distinct later change records
a new audit, even if a previous command once requested that value.

Partition pause locks only the named partition and changes `active` to `paused`
or `paused` to `active`. It refuses a `draining` partition in either direction;
this command does not define or change drain behavior. New admissions, fenced
ring preparation, claims, and attempt starts already check active mode. Admission
retries with identical existing input still resolve idempotently while paused.

Pause does not revoke a claim or release its reservation. An unstarted worker
receives the existing partition-mode start refusal and can use the existing
fenced decline/recovery paths. Started external work can finish, retry, or be
recovered through existing lease-fenced transitions. A start committed before
pause may still reach the provider afterward. Resume changes no coordinator
fence, expiry, FIFO state, counters, or rate slots.

Queue weight changes take partition then queue locks, matching preparation and
claim order. The adapter checks the requested positive weight against the
partition's locked maximum, including rejecting values beyond PostgreSQL's
integer range. It updates only an existing queue and does not provision a new
queue or change the partition's default weight. Empty, held, or leased queues
remain eligible for configuration updates.

Existing bounded deficit and funded-visit state are preserved on increases and
decreases. Already earned credit is neither increased nor repaid. The new weight
determines quantum at the next unfunded eligible visit. Current FIFO, lease,
hold, cursor, quota, and rate state remain intact. Weight never overrides rate
or concurrency ceilings.

A forward migration adds before/after mode and weight fields to scheduler audit.
A constraint requires complete, distinct values and the proper partition/user
scope for each action; unrelated audit records leave these fields null. Each
mutation and audit insertion commit in one transaction. An audit failure rolls
back the mutation. Normal scheduling and configuration writers serialize on the
same partition lock; these controls do not run inside claim transactions.

<a id="decision-0060-consequences"></a>
### Consequences

Applications can expose pause/resume and relative-share changes through supported
adapters instead of raw SQL. No authenticated router, drain control, provider or
user rate mutation, quota mutation, or default policy ranges are added. Lock wait
duration remains workload dependent. Milestone 4 lifecycle gaps and the remaining
Milestone 5 operations work retain their existing exit criteria.

Related: [queue hold](lifecycle.md#decision-0049),
[WDRR decisions](contracts.md#decision-0020),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0061"></a>
## 0061 — Job and delivery inspection

Status: Accepted Milestone 5 adapter slice; extended by [0062](#decision-0062).

<a id="decision-0061-context"></a>
### Context

Partition and queue inspection expose stored scheduling state, but operators
cannot directly diagnose a job's lifecycle or follow its outbox deliveries
through supported read-only ports. Expiry, cancellation, and worker outcomes
already expose stable job and delivery IDs.

<a id="decision-0061-decision"></a>
### Decision

Core exposes separate object-safe `JobInspectionRepository` and
`JobDeliveryInspectionRepository` ports. `PostgresInspectionRepository`
implements both alongside the existing partition and queue inspection port.
The application authorizes access before invoking these reads. They do not
use Redis, acquire row locks, write audit records, or authorize mutations.

A job point lookup returns its partition/user identity, FIFO sequence, cost,
stored state, admission/readiness/deadline timestamps, authorized-attempt count,
transition version (including zero before versioned transitions), cancellation
request, and whether its sequence matches the stored queue head. All eight
stored lifecycle states can be inspected. The head flag reports stored state,
not a verified FIFO invariant or a claim-eligibility decision.

A leased job also returns worker identity, lease and handoff expiries, optional
maximum expiry, and optional attempt-start timestamp. An expired lease remains
visible until a durable lifecycle transition releases it. The read does not
infer a terminal outcome or retry an uncertain attempt. A missing job returns
`None`. Payloads, payload references, application references, original-user
identity, and lease tokens are not returned.

Delivery history is scoped to one job and ordered by transition version through
the existing unique `(job_id, transition_version)` index. A validated 1–100 page
limit and exclusive version cursor bound returned rows. Continue after the last
returned version; a shorter page ends that statement's current result set.
Versions need not be contiguous. Empty results do not distinguish a missing job
from a job with no matching deliveries.

Delivery metadata includes stable IDs, event type, payload version, body byte
count, creation/publication timestamps, claim expiry, and database observation
time. Event bodies and claim generations are not returned. Publication state is
classified using `statement_timestamp()` for one stable cutoff per page:

- A stored publication marker takes precedence and reports `Published`.
- An unpublished live claim reports `Claimed`, including its final possible
  generation while that claimant can still acknowledge publication.
- Without a live claim, maximum generation reports `GenerationExhausted`.
- Another elapsed claim reports `ClaimExpired`; no claim reports `Pending`.

These are observations, not permission to dispatch or acknowledge. The publisher
still owns its fenced claim transaction. Invalid decoded values, malformed lease
metadata, or a zero-generation delivery with a claim expiry return sanitized
`InconsistentState`; storage failures return sanitized `Unavailable`.

Each query observes one PostgreSQL statement snapshot. Separate job and delivery
reads, and successive delivery pages, are not a shared frozen snapshot. New
deliveries and publication changes can appear between calls. Point reads use the
job primary key; history uses the existing job/version index. No migration or
index is added for this slice.

<a id="decision-0061-consequences"></a>
### Consequences

Applications can diagnose lifecycle and delivery progress without fetching
execution inputs or mutation tokens. The same reads work with read-only database
transactions. No authenticated management router, global backlog scan, automatic
repair, or publishing control is added. Synthetic query plans document access
paths, not production latency or contention guarantees.

Global unpublished browsing and bounded backlog health are now provided by
separate ports described in [0062](#decision-0062).

Related: [initial inspection](postgres.md#decision-0022),
[outbox publication](lifecycle.md#decision-0035),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0062"></a>
## 0062 — Bounded outbox backlog diagnostics

Status: Accepted Milestone 5 adapter slice.

<a id="decision-0062-context"></a>
### Context

Per-job delivery history helps trace a known job. Operators also need to browse
unpublished work across jobs and observe backlog health without an unbounded
count or scanning payload bodies. These reads must remain separate from the
publisher's fenced claim and acknowledgement transactions.

<a id="decision-0062-decision"></a>
### Decision

Core exposes `OutboxBacklogInspectionRepository` and
`OutboxHealthInspectionRepository`; the PostgreSQL inspection adapter implements
both. The application authorizes their global cross-job scope. They take no row
locks, mutate no claims, and work with read-only database transactions.

Backlog pages return the existing body-free `DeliverySummary` for unpublished
deliveries, including live claims and exhausted generations. Ordering matches
the existing partial backlog index: `(created_at, delivery_id)`. A validated
1–100 row limit and exclusive timestamp/ID cursor support continuation even if
the cursor delivery is published or removed before the next page.

Use both cursor fields from the last returned delivery without rounding. The
adapter rejects sub-microsecond or unsupported timestamps with `InvalidCursor`
instead of truncating them or panicking. It supports representable dates before
the Unix epoch. Initial and continuation statements have separate shapes so
the cursor becomes an index range bound rather than a nullable-OR filter.

Pages observe separate statement snapshots. Publication can remove rows and new
rows can appear between calls. An insertion at or before an already passed key
will not appear in that traversal. A short page describes that snapshot, not a
guarantee that future unpublished work cannot arrive. No body, lease token, or
claim generation is returned, and a page does not reserve its deliveries.

Health reads accept a validated 1–1000 delivery budget. One statement selects
the oldest unpublished prefix with at most budget plus one rows through the
existing backlog index. Windowing and aggregation operate after that limit.
The extra row only detects whether the prefix is the entire current backlog;
it is excluded from classification counts.

The result includes database observation time, sampled count, completeness,
oldest creation timestamp, and counts of sampled deliveries ready to claim,
with live claims, or with exhausted generations and no live claim. Pending
and expired reusable claims contribute to ready count. A live final-generation
claim remains claimed until it expires or is acknowledged. All classification
uses one `statement_timestamp()` cutoff, matching per-delivery observations.

An empty backlog still returns observation time, zero counts, no oldest timestamp,
and `complete = true`. Counts are exact for the sampled prefix, not estimates
of unsampled rows. When `complete = false`, a zero ready count does not establish
that the global publisher is idle. The oldest timestamp remains the oldest
unpublished delivery at that snapshot, even for an incomplete prefix.

Malformed sampled claim metadata returns sanitized `InconsistentState`; storage
failures return `Unavailable`. These observations cannot authorize publication,
acknowledgement, retries, or repair. Each read has its own statement snapshot.
No migration or new index is needed.

<a id="decision-0062-consequences"></a>
### Consequences

Applications can diagnose a global backlog with explicit sample limits and
continue browsing without relying on mutable row offsets. The budget bounds
logical sample size, not physical index work, lock waits, or latency. Query
plans record the synthetic access paths; workload and contention targets remain
open. No authenticated management router, global cached counter, automatic
recovery, or publisher policy change is introduced.

Related: [job and delivery inspection](#decision-0061),
[fenced publication](lifecycle.md#decision-0035),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0064"></a>
## 0064 — Queue dispatch diagnostic snapshots

Status: Accepted Milestone 5 adapter slice.

<a id="decision-0064-context"></a>
### Context

Queue inspection exposes a stored head and credit but does not explain how
partition capacity, shared user rates, holds, and head timing combine to block
progress. Separate reads can observe different commits. Operators need one
bounded point snapshot without running a claim or modifying WDRR state.

<a id="decision-0064-decision"></a>
### Decision

Core exposes an object-safe `QueueDispatchInspectionRepository` port returning
an optional `QueueDispatchSnapshot`. The existing PostgreSQL inspection adapter
implements it in a private child module. Application import paths and crate
dependencies remain unchanged. The caller authorizes the partition/user scope.

One statement joins the named queue, its partition, stored head, and resolved
shared user-rate key. Provider scope uses the partition's tenant and provider;
tenant-global scope uses the tenant and empty provider; namespace-global scope
uses empty tenant and provider. An absent rate row has no stored rate slot and
is not created by inspection. Missing partition or queue returns `None`.

The snapshot includes the existing queue summary, database observation time,
partition mode, rate scope, configured start intervals, optional stored user
interval, next rate slots, lease reservation counts and ceilings, configured
quantum, and maximum deficit. It preserves stored deficit and funded-visit state.
No credit is added, cursor advanced, slot charged, job changed, or audit written.
The point query does not scan the FIFO to establish the queue's true pending
count or head; existing bounded reconciliation remains a separate operation.

The result accumulates observed blockers rather than selecting one priority:

- Partition inactive, queue held, or stored queue empty.
- Head leased, not yet available, past its business deadline, or carrying a
  cancellation request. An expired lease remains leased until recovery.
- Provider leased or unstarted capacity at its current ceiling.
- Provider or resolved user rate slot later than database observation time.
- A stored shared user interval different from the partition's configured
  interval, which normal claim/attempt-start policy validation would refuse.

Due `retry_wait` heads have no state-only blocker after their persisted delay;
[0063](postgres.md#decision-0063) corrects their scheduling path. A future
pending or retry-wait head reports `NotYetAvailable`. All temporal comparisons
use one `statement_timestamp()` cutoff in the statement snapshot.

No blockers is not a claim or execution authorization. It does not establish
coordinator authority, cursor ordering, full handoff/request budget, or that a
later writer will observe unchanged policy. Stored credit below cost is not
reported as a permanent blocker: normal WDRR visits may still fund that queue.
Quantum and funded-visit metadata explain credit without mutating it.

Missing/terminal stored heads, invalid WDRR bounds, malformed decoded values,
and invalid stored intervals return sanitized `InconsistentState`; storage
failures return `Unavailable`. The reads work in read-only transactions and
return no payload bodies, original identity, or mutation tokens. No migration
or index is added. A bounded lateral lookup keeps the head sequence inside the
existing full FIFO index condition even with a long terminal history.

<a id="decision-0064-consequences"></a>
### Consequences

Applications can explain multiple simultaneous conditions in one snapshot and
resolve shared rate scope correctly without separate cross-provider reads.
Separate diagnostic calls still see independent snapshots. No global eligible
queue count, readiness forecast, repair, authenticated router, policy mutation,
or new dispatch guarantee is introduced. Query plans document synthetic access
paths and do not establish production latency or contention bounds.

Related: [initial inspection](postgres.md#decision-0022),
[provider flow](contracts.md#decision-0013),
[rate and concurrency](contracts.md#decision-0014), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0065"></a>
## 0065 — Audited provider start-rate updates

Status: Accepted Milestone 5 implementation slice.

<a id="decision-0065-context"></a>
### Context

[0014](contracts.md#decision-0014) requires durable, versioned,
audited rate changes without catch-up bursts. Initial policy provisioning is
create-only. The current next slot is not enough to preserve the last-start
bound across repeated changes, because an earlier update may extend that slot.

<a id="decision-0065-decision"></a>
### Decision

Expose a validated provider-only start interval, an application-authorized
rate-update port, and a separate read-only policy inspection port. Positive
intervals use the existing conservative microsecond normalization. Commands
carry partition, actor, reason, and desired interval; they change neither
provider concurrency nor any scoped-user rate policy.

Persist a positive provider rate-policy version and an optional last authorized
start anchor on the partition. The forward migration initializes version one
and derives existing anchors from the committed next slot minus the old interval.
That derivation is valid for the pre-update adapter, which advances slots only
at attempt start. A partition with no next slot keeps a null anchor. This is
metadata migration, not provisioning of deployment policy defaults.

A second forward migration installs a narrow compatibility trigger for older
replicas. It recognizes a provider-slot advance with the same version/interval,
a one-permit unstarted decrement, and an unchanged anchor. It derives the legacy
start anchor from that write. It does not infer a start from policy updates,
reservation releases, or a new writer's explicit anchor. The trigger and function
can be replayed without rewriting existing anchors.

Successful attempt start stores its existing conservative rate anchor with the
provider slot and job marker in the same transaction. Blocked, stale, or rolled
back attempts do not advance it. Policy changes and starts serialize on the
normal partition writer lock; no provider call occurs in the transaction.

A changed interval sets the next slot to the latest of database time, the old
committed next slot, and the stored last-start anchor plus the new interval.
Thus a slower rate applies to subsequent authorizations, while a faster rate
cannot pull an already committed slot forward. Repeated changes use the original
last-start anchor rather than reconstructing it from a previously extended slot.
Downtime creates no accumulated start credit. Existing unstarted claims must
still pass the normal current-rate check at attempt start.

Increment the policy version once per actual change and audit previous/current
intervals, versions, slots, and the retained last-start anchor with actor/reason
in the same transaction. Audit failure rolls the update back. Matching current
values return the stored snapshot without modifying timestamps, version, or audit.
Commands are serialized setters, not compare-and-swap operations; an intervening
different setting makes a later command a new change. Missing partitions return
`NotFound`. Version exhaustion and unrepresentable resulting timestamps refuse
mutation with sanitized errors.

Inspection returns the validated interval, policy version, last-start anchor,
and next slot in one read-only statement. No result authorizes execution.

<a id="decision-0065-consequences"></a>
### Consequences

Applications can safely tune provider start spacing independently of WDRR,
user rate, concurrency, and pause/drain controls. Lease tokens, job counters,
FIFO, and permits remain intact. The application's authorization and retry
policy remain outside the adapter. Numeric deployment ranges, concurrency
reconfiguration, user-rate mutation, and a management router remain separate
work; this slice does not change their guarantees.

Related: [attempt start](postgres.md#decision-0029),
[provider limits](contracts.md#decision-0015),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0067"></a>
## 0067 — Partition operational controls

Status: Accepted implementation contract for Milestone 5. Extended by
[0068](#decision-0068) for unstarted-cap mutation and
conservative caller/stored claim bounds.

<a id="decision-0067-context"></a>
### Context

Pause/resume and provider start-rate changes exist, but operators cannot stop
admission while finishing queued work or change concurrency without raw SQL.
The initial schema forbids lowering concurrency below existing reservations,
contrary to the non-revoking reconfiguration policy in 0014.

<a id="decision-0067-decision"></a>
### Decision

A drain command enters `draining` from active or paused mode under the normal
partition lock. It rejects new admissions while allowing fenced preparation,
claim, and attempt start for existing work. Retries retain their FIFO and rate
checks. Existing leases, WDRR credit, rate slots, and counters remain intact.
The command does not cancel jobs, wait for an empty partition, or automatically
change mode when empty. Existing inspection exposes pending/in-flight counts.

Stopping drain changes draining to active. A repeated target is a no-op. Stopping
drain on a paused partition returns `Paused`; ordinary pause/resume still refuses
draining, so the controls cannot silently undo each other's mode. Started
workers can finish in all modes. Legacy dispatch writers treat draining as
unavailable: during mixed-version rollout they remain safe but can delay drain
progress until upgraded. Deploy compatible dispatch writers before relying on
uninterrupted draining.

Provider concurrency updates set a positive PostgreSQL-integer maximum under
the partition lock, increment a dedicated positive policy version, and audit
before/after limits and versions. The unstarted cap is unchanged and remains a
lower bound for the requested maximum; reducing that cap is separate work.
Decreases may leave existing `in_flight` above the new maximum. Preserve those
leases and block new claims until the count falls below the maximum. Existing
unstarted claims may start because their permits are already reserved. Neither
start-rate policy nor worker timing/handoff configuration changes.

Remove only the original `in_flight <= max_in_flight` database check. Keep
nonnegative counts, `unstarted <= in_flight`, the unstarted cap, and all other
constraints. Read-only concurrency inspection reports current maximum,
unstarted cap, reservations, and policy version; it never authorizes execution.
Bounded counter repair retains its conservative refusal of counts above current
limits, even when an intentional decrease explains those counts.

Both setters return not-found for missing partitions, serialize concurrent
retries, and commit audit atomically. Matching concurrency values do not change
version or audit. Version exhaustion and invalid limits refuse mutation.
Applications authorize actors; no authenticated management router is added.

<a id="decision-0067-acceptance-checklist"></a>
### Acceptance checklist

- Audited, idempotent drain/resume with paused-mode isolation and rollback.
- New admission blocked; duplicate admission and existing work still progress.
- Draining preparation, claim, start, completion, and diagnostics agree.
- Versioned concurrency increases/decreases preserve leases and block new claims.
- Concurrency inspection, concurrent no-ops, validation, overflow, and rollback.
- Fresh migration, upgrade/replay, catalog checks, and existing-path regressions.

<a id="decision-0067-consequences"></a>
### Consequences

A partition can finish accepted work without new admission, although held queues,
future retries, or unavailable providers can prevent it becoming empty. Operators
can reduce concurrency safely without revoking permits. Numeric deployment
ranges, user-rate mutations, unstarted-cap changes, and management HTTP remain
separate work.

<a id="decision-0068"></a>
## 0068 — Audited unstarted capacity control

Status: Accepted Milestone 5 implementation slice.
Amends the claim-cap comparison in [0028](postgres.md#decision-0028) and
extends [0067](#decision-0067).

<a id="decision-0068-context"></a>
### Context

Concurrency updates retain the unstarted cap as their minimum permitted value.
Changing that cap still requires raw SQL. Claim currently requires exact equality
between its caller-supplied cap and stored policy, so changing the durable cap
would stop a runner using an older configuration rather than apply a safe bound.

<a id="decision-0068-decision"></a>
### Decision

An application-authorized setter changes one partition's positive unstarted cap
under the normal partition writer lock. The requested value must fit a PostgreSQL
integer, not exceed current provider concurrency, and not be below the current
unstarted reservation count. Busy decreases return a structured refusal; callers
may retry after attempt start, decline, cancellation, or recovery releases those
reservations. No existing lease or handoff deadline is revoked or changed.

Persist a dedicated positive unstarted-capacity policy version initialized to one.
Each actual change increments it once and audits old/new caps and versions with
actor and reason in the same transaction. Missing partitions, no-ops, validation
refusals, and version exhaustion do not mutate policy or audit. Audit failure
rolls back the update. A separate read-only inspection port exposes caps, counts,
and this version without authorizing execution. Concurrency and rate-policy
versions remain independent.

Claims use `min(stored max_unstarted, caller HandoffLimits.max_unstarted)` as their
capacity ceiling, under the partition lock and in the final reservation update.
A lower stored cap applies immediately without refreshing the caller. A lower
caller cap remains a conservative bound after a stored increase; raising that
caller bound requires application configuration refresh. The stored cap remains
the global ceiling across all replicas; a smaller caller bound also compares
against the shared count, not a process-local count. Timing validation, WDRR,
FIFO, rate authorization, and coordinator/token fencing retain their contracts.

Older claim writers reject a changed cap on mismatch and remain safe, but their
runners may stop until reconfigured or upgraded. Deploy compatible claim writers
before relying on live cap reconfiguration. No timing/default policy, worker pool,
HTTP router, or user-rate mutation is introduced.

<a id="decision-0068-acceptance-checklist"></a>
### Acceptance checklist

- Public object-safe mutation and inspection ports with structured refusals.
- Fresh migration, upgrade, replay, catalog shape, and audit validation.
- Serialized setters, busy/over-concurrency refusals, no-op, overflow, rollback,
  and read-only inspection with sanitized errors.
- Claims enforce both stale larger caller caps and smaller caller caps without
  failing solely because the stored value changed.
- Existing leases start/release normally; lowering the cap then concurrency
  preserves all reservations and prevents new claims beyond either ceiling.

<a id="decision-0068-consequences"></a>
### Consequences

Operators can lower the unstarted cap and then the concurrency maximum through
supported adapters. A busy decrease waits for existing handoffs to progress;
it does not rewrite their leases or silently change the schema's count bounds.
A conservative caller configuration can reduce utilization until refreshed.
Numeric operational ranges, shared user-rate updates, and management HTTP remain
separate work.

<a id="decision-0069"></a>
## 0069 — Partition operational diagnostics

Status: Accepted Milestone 5 implementation slice.

<a id="decision-0069-context"></a>
### Context

Partition controls can pause, drain, and tune capacity, but inspection cannot
page through a partition's active queues. Existing partition summaries expose
stored counts and a fence without the owner, database observation time, rate
slot, policy versions, or combined provider blockers. Operators need these
observations to investigate a slow drain without raw SQL.

<a id="decision-0069-decision"></a>
### Decision

Add a read-only partition health point query and a separate bounded active-queue
page. Applications authorize access; neither port authorizes admission, claim,
attempt start, renewal, or mutation. No management HTTP router is introduced.

Health uses one statement snapshot and database observation time. It includes
the stored partition summary, coordinator owner and unowned/live/expired status,
provider start interval/next slot, and provider rate/concurrency/unstarted-cap
versions. It reports all observed partition dispatch blockers: paused mode,
zero stored pending count, full concurrency, full unstarted capacity, and a
future provider slot. Draining alone does not block existing work. Counts may
exceed a decreased concurrency maximum without being corrupt.

Coordinator state describes the persisted lease at observation time; it does
not establish the caller's authority or prevent a new coordinator acquiring it.
Health does not scan jobs or reconcile counters. No reported blockers does not
prove an eligible head exists, and zero stored counts do not certify a completed
drain. Global and per-user admission quotas, local caller caps, user rate, FIFO,
credit, and readiness still require their normal scheduling checks.

Active-queue pages select only queues with stored `pending_count > 0`, including
held queues and queues with leased or retry-wait heads. Sort by the immutable
partition-scoped ring position, with an exclusive optional cursor and a 1–100
limit. Cursors must be positive PostgreSQL integers. Fetch at most limit plus
one queue candidates before looking up their stored heads; return at most the
limit. A continuation is the last returned ring position when a lookahead queue
exists. No continuation means the end of that statement snapshot, not a global
queue count or a stable view across calls.

The additive `scheduler_inspect_active_queues` partial index covers positive
pending counts, including held queues. Scheduling retains its separate active-ring
index excluding held queues. No scheduling predicate or mutation path changes.

Return existing sanitized queue/head summaries and database observation time.
Omit payloads and mutation tokens. Missing partitions return not-found; an
existing partition with no active queues returns an empty page. Decode only
returned queues: an inconsistent lookahead queue must not invalidate an earlier
valid page. Missing or terminal heads in returned queues produce a sanitized
inconsistent-state error, preserving the existing inspection contract.

Admissions and lifecycle transitions may change active membership between
pages. Newly active queues behind the cursor can be missed until a fresh pass;
queues becoming inactive disappear. Pagination neither moves the WDRR cursor
nor claims fair scheduling order. It supports inspection, not work discovery.

<a id="decision-0069-acceptance-checklist"></a>
### Acceptance checklist

- Separate object-safe health and queue-page ports, bounded cursor validation.
- One-statement observations, missing/empty scopes, and partition isolation.
- Combined blockers, draining, expired/unowned coordinator, decreased ceilings,
  positive policy versions, and sanitized invalid-state handling.
- Active-only ordered pages, lookahead, head metadata, and changing membership.
- Read-only transaction support without row locks or scheduling mutations.
- Sparse/dense query-plan evidence for bounded active-ring and head lookups.

<a id="decision-0069-consequences"></a>
### Consequences

Operators can inspect partition-wide conditions and discover its active user
queues before using existing per-queue dispatch diagnostics. Aggregate eligible
counts, oldest eligible age, metrics export, reconciliation, dashboards, and
management authentication remain separate capabilities.

<a id="decision-0070"></a>
## 0070 — Audited retry wake

Status: Accepted Milestone 5 implementation slice; extended by
[0073](management.md#decision-0073).

<a id="decision-0070-context"></a>
### Context

Workers and recovery can schedule delayed retries, and inspection shows their
readiness times. Operators cannot currently shorten a retry delay through a
supported adapter after an outage is resolved. Changing readiness must not
revive terminal work, bypass FIFO, or accidentally target a later retry cycle.

<a id="decision-0070-decision"></a>
### Decision

Expose an application-authorized per-job retry-wake command carrying actor,
reason, stable job ID, and the positive lifecycle transition version observed
for that retry. It changes only a future `ready_at` to PostgreSQL time for an
unleased, uncancelled `retry_wait` job that is still its user queue's head and
has an unelapsed business deadline. Missing jobs, stale versions, other states,
non-head jobs, cancellation requests, and elapsed deadlines refuse mutation.

Discover immutable routing identity without a job lock, then lock partition,
queue, and job in normal writer order and revalidate identity, version, state,
and head. No global capacity or user-rate lock is needed because membership,
reservations, and rate state do not change. An already due matching retry is a
no-op with no audit entry. Held or paused work may be made due, but retains its
hold/mode and all normal dispatch gates. Draining retains its existing semantics.

A successful wake records job/queue scope, actor, reason, old/new readiness, and
the unchanged retry transition version atomically. Audit failure rolls back the
readiness update. Recheck deadline safety on the write and after audit before
commit. There is no terminal event or outbox insertion for this administrative
readiness change.

Keep job state `retry_wait`, FIFO sequence/head, WDRR credit and ring position,
attempt count, lifecycle transition version, leases, counters, and rate slots
unchanged. The transition version identifies the existing retry cycle; it does
not increment for an in-cycle readiness adjustment. A repeat while that retry
is already due is a no-op. A normal claim advances the lifecycle version and
leaves retry-wait, already rejecting the older wake command. A subsequent retry advances the version again;
commands must use the value from inspection, not an assumed retry ordinal.
This is a conditional setter, not an operation ID with a permanently replayable
response.

The command waives an existing retry delay; it neither creates a retry cycle,
changes retry policy or attempt budget, nor authorizes provider execution.
Normal fenced preparation, claim, and attempt start still apply. Applications
must authorize this policy override. No HTTP router, bulk retry operation,
terminal-job replay, or wake notification transport is introduced.

<a id="decision-0070-acceptance-checklist"></a>
### Acceptance checklist

- Object-safe command port with a bounded observed transition version.
- Replayable forward audit migration with scope/value constraints.
- Concurrent duplicate wakes produce one audit and preserve lifecycle state.
- Stale versions, leased/terminal/pending states, non-head work, cancellation,
  missing jobs, and elapsed deadlines cannot mutate readiness.
- Locked writer revalidation, audit rollback, and deadline-safe rollback.
- A real scheduled retry becomes claimable through the existing fenced path;
  FIFO, held/paused gates, attempts, counters, and outbox remain correct.

<a id="decision-0070-consequences"></a>
### Consequences

Operators can shorten a known retry cycle's delay using a reviewed, audited
command. They must inspect the current version again after a later retry cycle.
Scoped, authenticated HTTP retry wake is now provided by
[0073](management.md#decision-0073) through a separate scoped port. Terminal
replay, automatic outage policy, user-rate mutation, other management HTTP, and
metrics remain separate work.

<a id="decision-0079"></a>
## 0079 — Bounded partition eligibility diagnostics and recovery guidance

Status: Implemented Milestone 5 bounded diagnostics and recovery-guidance slice.
Builds on [0064](#decision-0064),
[0069](#decision-0069), and
[0078](management.md#decision-0078).

<a id="decision-0079-context"></a>
### Context

Point health and queue diagnostics cannot summarize how many active queues have
observed dispatch blockers or how old ready eligible heads are. Operators also
need a supported sequence for diagnosing saturation, failed workers, and drift.
This extends the current unmerged operations branch into one diagnose-and-recover
package, retaining small contract, implementation, live-test, and progress commits.

<a id="decision-0079-decision"></a>
### Decision

Add a transport-neutral `PartitionEligibilityInspectionRepository` port and
`EligibilityLimit` (1–1000). The PostgreSQL inspection adapter observes one
partition and the oldest ring-position prefix of queues with stored positive
pending count. Limit queue candidates to budget plus one before bounded stored
head and shared-rate lookups, using the existing inspection active-queue index.
Use one statement snapshot and database observation time, without row locks or
writes. There is no cursor: incomplete samples require a larger permitted budget
or queue inspection, not summing independent snapshots into an exact total.

Classify at most the requested budget; use the additional queue only to detect
incompleteness and do not decode it. Return observation time, sampled queue count,
completeness, eligible queue count, and counts for each observed queue dispatch
blocker. Multiple blockers may count the same queue; their sum is not the number
of blocked queues. Reuse queue diagnostic validation and classification, including
all shared user-rate scopes, due retries, held queues, paused partitions, provider
capacity/rate gates, and stored-user interval mismatch. Draining permits accepted
work. Credit does not establish eligibility: a normal WDRR visit may fund it.

Eligible means no diagnostic blockers at that observation. It does not establish
coordinator authority, cursor/credit selection, remaining execution budget, actual
network start, or future eligibility. Missing/terminal sampled heads and invalid
sampled metadata return sanitized inconsistent state. An absent partition differs
from an existing empty partition (complete, zero counts, no eligible age).

Return the minimum `ready_at` among sampled eligible heads as
`oldest_eligible_ready_at`. HTTP also returns `oldest_eligible_ready_age_us`, the
nonnegative database-observation time minus this timestamp as a decimal string.
Both fields are null when no sampled eligible head exists. This measures time
since persisted readiness, not continuously eligible duration, admission age,
provider latency, or an SLO violation. Retry/wake changes may move readiness.
Incomplete counts and oldest timestamps describe only the sampled prefix; they
are never exact partition totals or the oldest eligible head in the partition.

Add a standalone opt-in `partition_eligibility_router`, requiring the existing
application `ManagementAuthorizer` and the new read port. Independent exact
partition permission `InspectEligibility` precedes parsing and storage.
`GET /v1/partitions/{namespace}/{tenant}/{provider}/eligibility` accepts only
`limit` (default 100, 1–1000). Existing constructors retain their routes and
requirements. Responses use bounded integer counts, UTC timestamps, required
nullable age fields, no-store, Bearer challenge, and sanitized 400/401/403/404/
500/503 errors. No payload, identity list, or mutation token is exposed.
Shared Utoipa routes generate a matching profile and the full API artifact.

Add operator runbooks covering saturation/blocked queues, coordinator failover
and stuck leases, lifecycle recovery, outbox backlog/provider outage, bounded
reconciliation/repair, backup restore, and graceful termination. Explain supported
HTTP commands versus application-owned runtime/hosting actions and remaining
limitations; diagnostics never authorize execution or raw active-job deletion.

<a id="decision-0079-acceptance-checklist"></a>
### Acceptance checklist

- Typed object-safe public port/limit and single-statement bounded PostgreSQL
  adapter, with existing per-queue validation and blockers shared by both reads.
- Exact/partial/empty/missing observations, simultaneous blockers, retry/lease/
  held/paused/draining behavior, readiness age, all rate scopes, scope isolation,
  malformed sampled versus lookahead metadata, read-only/unchanged-state checks.
- Synthetic sparse/dense EXPLAIN evidence for candidate bounds and indexed stored
  head lookup; distinguish query-plan observations from production performance.
- Explicit HTTP permission before parsing/storage, constructor/profile isolation,
  closed inputs, null/age semantics, sanitized errors, and PostgreSQL HTTP tests.
- Generated OpenAPI/collection drift checks, real HTTP workflow assertions,
  actionable runbooks linked from the documentation index, and verified progress.

<a id="decision-0079-consequences"></a>
### Consequences

Operators get bounded aggregate diagnostics and a supported recovery workflow in
one branch. A sample is not reconciliation or a completed-drain certificate.
Unbounded global eligibility totals, metrics export, automatic repair, policy
mutation, dashboards, Redis projections, and deployment automation remain open.

<a id="decision-0079-implementation-evidence"></a>
### Implementation evidence

Core exports the object-safe port and bounded limit; the PostgreSQL adapter
shares point-dispatch validation and classification without changing scheduling
writes. The HTTP extension keeps independent authorization and validates adapter
sample/age consistency. Rust tests cover public composition, query bounds,
complete/partial/null age semantics, scope and authorization, all shared-rate
scopes, retries/leases/drain, corrupt sampled/lookahead heads, and read-only state
preservation. Sparse/dense PostgreSQL 17 plans with long terminal history retain
bounded active-index candidates, indexed FIFO heads, and lateral rate probes.
The operator runbooks distinguish supported transitions from application-owned
hosting, signal handling, provider reconciliation, and backup/restore work.

The real Axum/PostgreSQL collection passes 116 requests and 511 assertions,
including partial-prefix readiness age before lifecycle transitions and complete
held-queue blockers with null eligible age after repairs. Closed/duplicate/bounded
queries and global-only credentials are refused. Existing workflows remain in the
same collection; syntax/schema lint and generated-artifact checks pass locally.

<a id="decision-0102"></a>
## 0102 — Shared user-rate controls

Status: Implemented; package verification recorded in the milestone plan.

<a id="decision-0102-context"></a>
### Context

The roadmap requires shared user-rate mutation. Existing partition provisioning
supplies the initial interval, and the first start creates a shared rate row.
Claim and attempt start currently refuse an interval differing from that initial
partition setting. Merely adding a setter would strand accepted work. The same
row can govern several partitions, so a partition permission cannot authorize
changing its tenant-wide or namespace-wide policy.

<a id="decision-0102-decision"></a>
### Decision

Expose independent update and inspection ports addressed by the existing typed
`UserRateKey`: provider, tenant or namespace plus effective user. Update an
existing rate row only; an absent row returns `NotFound`, without creating a
partition, queue or policy. Applications authorize the exact shared target.
Commands carry authenticated actor, reason and validated `UserRateLimit`.
This is a serialized desired-state setter, not compare-and-swap. Matching
intervals return the current snapshot without audit or version changes.

A forward migration adds a nullable last-authorized-start anchor. Bootstrap
existing anchors once from next-allowed minus the old interval. New start writers
persist the anchor with both slots and the job start marker. A narrow legacy
trigger infers it only for a slot change with unchanged interval, version and
anchor; policy updates increment the version and cannot masquerade as starts.
Replay must preserve a null anchor on a never-started row after policy changes.
Upgrade readers before enabling updates: old claim/start writers can safely
refuse changed policies but cannot guarantee progress for them.

A changed interval increments the positive policy version once and sets the next
slot to max(database time, old slot, last-start anchor + new interval). Retain
the original anchor across repeated changes; faster settings cannot pull a
committed slot forward or create catch-up credit. Refuse version/timestamp
exhaustion. Lock the exact shared row; never acquire partition locks afterward.
Starts keep partition → shared rate → queue → job lock order. Setter and start
serialize on the shared row across all participating partitions. No external
calls occur inside transactions.

Claims use the current shared interval/version when the row exists; the
partition interval supplies only the absent-row initial policy. Preserve the
legacy version-one mismatch refusal so inconsistent initial partition defaults
are detected. An explicitly updated version supersedes that default. Attempt
start requires the claim's current scope/version and uses the locked shared
interval; a changed version blocks the old unstarted claim for normal decline
and redispatch. New claims then progress with the current setting. Diagnostics
must use the same distinction. No scope conversion, partition-default update,
queue credit, FIFO, lease, capacity, lifecycle or provider-policy change occurs.

Record exact scope/user, actor/reason, old/new intervals, versions, slots and
retained anchor atomically in scheduler audit. Extend its scope constraints for
the exact shared target, preserving existing audit rows and constraints.
Inspection returns interval/version/anchor/slot in one read-only statement and
never grants execution authority. Optional known-abort retry follows 0090;
retain original command and reacquire/revalidate the row on each attempt.
Legacy `new` remains single-attempt; unknown commits are never retried.

A separate opt-in management extension must use independent exact shared-target
permissions for inspect/update, including tenant and namespace scope. Partition,
job, outbox, metrics and capacity grants imply no such authority. Authenticate
and authorize before parsing mutation bodies. Generated OpenAPI and live HTTP
workflows must cover all scopes, denial and repeated desired state.

<a id="decision-0102-http-contract"></a>
### HTTP contract

Add separate `user_rate_inspection_router` and `user_rate_management_router`
constructors. The inspection constructor registers only the three GET routes;
management adds their three PUT routes. Corresponding OpenAPI profiles are
`UserRateInspection` and `UserRateManagement`. Applications compose them explicitly
with other routers; existing constructors retain their current capabilities.

| Shared target | GET and PUT path |
| --- | --- |
| Namespace user | `/v1/user-rates/namespaces/{namespace}/users/{effective_user}` |
| Tenant user | `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/users/{effective_user}` |
| Provider user | `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/providers/{provider}/users/{effective_user}` |

Identifiers are opaque, percent-encoded single path segments with existing typed
UTF-8 bounds. Do not use empty path segments, a sentinel tenant/provider, a
partition lookup, or caller-supplied scope fields to represent wider keys.
Operation IDs are `inspectNamespaceUserRate`, `inspectTenantUserRate`,
`inspectProviderUserRate`, and the matching `set…UserRate` names.

A new independent `UserRateAuthorizer` verifies the Bearer credential and grants
`InspectUserRate` or `SetUserRate` for a `UserRateTarget` containing the exact typed
`UserRateKey` and operation. It returns the authenticated actor. No existing
partition/job/global authorizer is consulted or provides an implicit grant.
Authorization must finish before mutation content type, JSON body, interval or
reason validation and repository calls. Invalid path identifiers cannot identify
a target and are refused before storage. Never accept actor or key overrides in
the mutation body.

PUT uses a closed `UserRateRequest` object with required `start_interval_us` and
`reason`. The interval is a canonical positive decimal string bounded by signed
PostgreSQL BIGINT and existing timestamp validation. Reason uses the bounded
sanitized `ErrorCode` contract. Bodies are limited to 4096 bytes and require JSON
content type. GET returns the existing generic `RatePolicy` shape: decimal string
interval/version and required nullable RFC3339 start anchor/next slot fields.
PUT returns `RateOutcome` with `changed` or `already_in_requested_state` and the
current policy. No payload, credential, lease token or job ownership is returned.

Both operations return 404 for an absent exact rate row. PUT never provisions it.
Use existing sanitized errors: 400 invalid input/timestamp interval, 401 missing
or invalid credential with Bearer challenge, 403 denied exact operation/key,
409 version exhaustion, 500 inconsistent adapter/stored state, and 503 unavailable
authorization/storage. PUT additionally returns 413 for oversized body and 415 for
unsupported content type. Existing method/fallback behavior and `Cache-Control:
no-store` apply. A policy read grants no execution authority and is not a commit
receipt for an uncertain prior command.

OpenAPI must be generated from the same typed DTOs/path parameters and registered
handlers. Preserve existing profiles and include both new constructor profiles in
contract checks. The collection generator must add all six operations with
independent synthetic credentials. Live fixtures must seed existing rows for each
scope, verify inspect/update/repeat and actual audit target/actor, distinguish
missing keys, reject actor spoofing and malformed/oversized input, and prove
partition/global credentials and read-only grants cannot mutate shared policy.

<a id="decision-0102-acceptance-checklist"></a>
### Acceptance checklist

- [x] Public typed update/inspection contracts and external-consumer tests.
- [x] Replay-safe anchor migration, catalog/backfill/legacy-start tests.
- [x] Exact shared-target audit scope migration and constraint tests.
- [x] Audited setter/inspection with rollback, bounds, no-op and all scopes.
- [x] Claim/start/diagnostics integration and cross-partition contention tests.
- [x] Known-abort retry, exhaustion/drop and competing policy/start tests.
- [x] Independent opt-in HTTP permissions, DTOs, generated artifacts and Rust tests.
- [x] Live HTTP fixture and saved repeat/denial workflows.
- [x] Operations/upgrade guidance, regressions and milestone evidence.

<a id="decision-0102-consequences"></a>
### Consequences

This supplies per-user shared overrides after row creation; it does not change
scope or proactively configure absent users. Applications retain deployment
policy and authorization. Functional concurrency/failure checks remain required;
representative load testing stays deferred under [0094](delivery.md#decision-0094).

Related: [rate policy](contracts.md#decision-0014),
[provider updates](#decision-0065),
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0102-current-implementation-evidence"></a>
### Current implementation evidence

Core exposes independent object-safe update/inspection ports using `UserRateKey`;
its external-consumer test exercises provider, tenant and namespace targets.
The forward anchor migration bootstraps existing slots once, retains null anchors
after policy-only changes, and tracks legacy starts without changing policy. Its
PostgreSQL regression inspects constraint/trigger definitions, explicit and legacy
anchors, rollback and repeated raw/SQLx migration. Exact shared-target audit constraints now cover all three scopes, required changed
values and replay while retaining old audit entries. The PostgreSQL setter/inspection now preserve exact scope and anchor/slot bounds,
audit once, and expose explicit known-abort retry. Tests cover all scopes, absent
and never-started rows, timestamp/version exhaustion, concurrent setters, audit
rollback, retry exhaustion/nonretryable/legacy behavior and dropped backoff.
Claim/start and shared queue/partition diagnostics now recognize explicitly updated
versions while retaining version-one initial mismatch checks. A real two-partition
fixture blocks old claims without mutation, declines them, claims again and races
starts: exactly one shared slot is authorized with the current interval/anchor.
HTTP and final package acceptance remain pending. Upgrade readers
before enabling policy mutation in a running deployment.

The backoff race fixtures now re-read competing same/different desired state and
current version exhaustion. A real fenced attempt start commits while a policy
setter waits after an injected abort; retry retains that marker/provider/queue
state and audits the newly committed shared anchor/slot. These are bounded fixture
races, not engine deadlock-cycle or uncertain wire-commit acceptance.

The management crate now installs the three GET routes through the inspection
constructor and all six GET/PUT operations through management. Fifteen constructor
profiles are checked against their actual router registrations. Unit HTTP tests
cover exact typed keys, independent inspect/set grants, authenticated actor,
authorization before malformed/oversized body parsing, closed bodies, canonical
intervals, sanitized domain errors, read-only route exclusion and encoded identity.
The PostgreSQL HTTP scenario checks all scopes, changed/no-op state, exact audit
actor/target and absent rows without provisioning. Generated OpenAPI and base
collection requests exist. The live loopback/PostgreSQL workflow now passes 164
requests and 718 assertions, including exact shared inspect/update/repeat, grant
separation, absent/forbidden keys, actor spoofing, invalid intervals and oversized
body/media cases. Shutdown verifies exactly three authenticated exact-key audit
changes; repeats and denials contribute none.

The [operations procedure](../operations/diagnose-dispatch.md#shared-user-rate-policy-updates)
now documents both constructors/profiles, exact scope paths, independent tokens,
closed desired-state requests, outcomes and reader-upgrade order. This completes
the 0102 library/HTTP package; broader main implementation and deferred deployment/
load acceptance remain tracked in the requirement inventory.

<a id="decision-0117"></a>
## 0117 — Outbox health by dispatch eligibility

Accepted. Amends [0062](#decision-0062) and
[0076](management.md#decision-0076) to follow the
[0116 dispatcher](lifecycle.md#decision-0116).

After a database clock change an unpublished row can have a future creation
time. Classify the bounded creation-ordered sample at one statement timestamp.
Live claims take precedence, including the final generation. Without a live
claim, exhausted generations remain exhausted. For reusable deliveries use
claim expiry when present and creation time otherwise. Count those due by
the observation as ready and the rest as `not_yet_eligible`.

The four counts must sum to the sample size, excluding the completeness
lookahead. The new count is required in core and HTTP, and is visible in the
console and the `wdrr_outbox_not_yet_eligible_deliveries` gauge. Page order,
continuation, publication authority and sample bounds are unchanged.

Acceptance covers clock skew, boundary equality, transition to claimability,
final-generation precedence, complete and partial samples, read-only HTTP,
metrics and console rendering.
