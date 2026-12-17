# 0002 — WDRR scheduler design

Status: Active library design.

## Status and scope

This document defines the library contract. PostgreSQL owns durable scheduling;
applications supply handlers, publishers, authorization, provider clients and hosting.
The workspace contains core, PostgreSQL, runtime, management and cache crates.

The [implementation inventory](implementation-status.md) maps requirements to
source and tests. The [completion audit](decisions/delivery.md#decision-0110)
records functional verification. [0109](decisions/delivery.md#decision-0109)
excludes application deployment from library completion;
[0094](decisions/delivery.md#decision-0094) defers representative load,
performance and storage acceptance. Read the [roadmap](0003-implementation-plan.md)
for delivery status and the [decision index](decisions/README.md) for rationale.
Documentation organization follows [0111](decisions/delivery.md#decision-0111).

Internal modules group queue operations, partition policy, dispatch, lifecycle,
recovery and outbox contracts/adapters. Runtime partition orchestration and
worker execution have separate groups; management job routes and conversions
share a job module. Public crate-root imports, feature boundaries, tracing
targets and scheduling transactions retain their contracts. See the
[module organization guide](../.github/agent-guides/implementation.md#module-organization)
for the current source layout.

## Guarantees and limits

- Strict weighted deficit round robin (WDRR) operates independently per
  `(namespace, tenant, provider)` fairness partition. Each effective user has
  one FIFO within that partition. The provider partition is a shared dispatch
  lane, not a second durable FIFO after WDRR selection.
- All application and scheduler replicas share one durable queue, WDRR state,
  rate state, and lease state. Process memory and Redis do not decide who runs.
- Provider start rate, provider concurrency, and a configurable user rate scope
  are separate ceilings. Weight controls relative service *under contention*;
  it cannot override a ceiling. The accepted
  [rate/concurrency policy](decisions/contracts.md#decision-0014) authorizes
  rate at fenced attempt start, while claim reserves in-flight capacity. The
  [provider limits value contract](decisions/contracts.md#decision-0015)
  validates a start interval and maximum leased reservations. The claim and
  attempt-start adapters enforce the respective durable ceilings.
- Strict mode is work-conserving among eligible user queues: one user's hold,
  retry, lease, or user-rate limit cannot logically stall another ready user.
  Smooth provider starts require enough aggregate eligible demand and capacity;
  they are not a promise of constant completion throughput.
- Exact strict WDRR orders committed claim decisions. Failed handoffs may make
  actual provider calls start in a different order; fenced attempt-start
  authorizations enforce rate ceilings, not perfectly timed network starts.
  The [bounded handoff policy](decisions/contracts.md#decision-0017)
  defines the accepted fairness and recovery boundary.
- There is at most one leased head per user queue in the initial version. A
  retry-waiting or leased head blocks later jobs in that queue, but cannot block
  another user queue or provider partition.
- A committed job is at least once work. Exactly once external calls are not
  promised; an application should supply a provider idempotency key when one is
  supported.
- Queue outcomes and lifecycle events are durable. External event delivery is
  at least once through an application-supplied outbox publisher.

There is no global FIFO across users or providers, no built-in message broker,
and no promise of equal wall-clock throughput when handlers have different
latencies, a user rate cap binds, or a queue allows only one in-flight head.
Strict WDRR describes committed claim decisions, subject to the handoff and
eligibility conditions above.

## Runtime topology

```mermaid
flowchart LR
    A[Application replicas] -->|admit and lifecycle commands| DB[(Scheduler PostgreSQL)]
    C[Coordinator replicas] -->|fenced WDRR claims| DB
    DB -->|fenced job lease| W[Worker replicas]
    W --> P[Application provider handler]
    W -->|outcomes| DB
    DB --> O[Transactional outbox]
    O --> I[Application supplied publisher]
    DB -.-> R[Redis cache and wake hints]
    C -.->|optional hints| R
    C -->|authoritative fallback| DB
```

Deploy the scheduler PostgreSQL primary on resources isolated from application
write models and read-model projections. Coordinator, API/admission, and worker
roles may use one binary but need independently bounded connection pools and
scaling policies. Many workers can execute provider calls concurrently; each
strict partition has one serialized claim decision stream.

Each container has an ephemeral instance ID. A coordinator obtains a short
database lease on a partition. Takeover increases a monotonic scheduler fence.
The [fence value contract](decisions/contracts.md#decision-0006) bounds its
generation to a positive PostgreSQL `BIGINT`; only the durable partition
lease transition advances it.
The claim transaction locks and verifies the partition row, owner, fence, and
expiry before changing WDRR or provider state. A former owner cannot claim
after takeover. Existing job leases remain valid independently of coordinator
leadership; their unique job lease tokens fence completion and renewal. A
Kubernetes leader lease may reduce contention but cannot replace these checks.
The PostgreSQL [coordinator lease adapter](decisions/postgres.md#decision-0026)
acquires and renews the partition lease. Each lane checks for a positive
signed whole-microsecond duration before dispatch and rejects spans
that cannot fit anywhere in UTC years 0001–9999. PostgreSQL time after
the lock determines whether the actual expiry fits that range. A renewal
or same-owner acquisition preserves the longer live expiry and its fence.
An expired fence cannot be renewed. If a live lease expires between the
locked read and the write, same-owner acquisition can still claim a new
generation under that lock. PostgreSQL rechecks both the old lease's
expiry and the requested deadline after the write. Acquisition and renewal finish rollback
on refusal or pre-commit error before returning or retrying, so a rejected
transition releases the partition for the next dispatch. The
[fenced claim adapter](decisions/postgres.md#decision-0028) rechecks its owner,
fence and expiry before and after creating an unstarted lease.

## Partition and rate scopes

Provider partitions own their ring, provider policy, pending capacity, retry
defaults, coordinator lease, and operational state. A paused or slow provider
does not block another provider. The same effective user may have independent
FIFO queues in different provider partitions.

The user rate key is configured separately from the fairness partition:

| Scope | Shared rate key |
| --- | --- |
| `provider_only` | Namespace, tenant, provider, effective user |
| `tenant_global` | Namespace, tenant, effective user |
| `namespace_global` | Namespace, effective user |

The [user-rate value contract](decisions/contracts.md#decision-0016)
validates a positive start interval with the same conservative precision as
the provider interval; the selected scope determines which durable rate key
will share that value. No current code persists or enforces these ceilings.

The effective user is resolved by the application before admission, and the
resolved identity is persisted on the job. Resolution failures reject or retry
admission; they must not silently change the user's fairness share. Policy
changes apply to future scheduling decisions and attempt-start authorizations,
including already admitted work unless the specific policy says otherwise.
Disabling admission alone does not erase or cancel already accepted jobs.

## Durable state and indexes

The following is a logical view. The first versioned migration now creates
these entities for admission and reserves fields for later transitions. The
implemented schema and transaction choices are recorded in
[decision 0021](decisions/postgres.md#decision-0021). Later Milestone 2 and 3
work may add constraints and indexes while preserving the invariants.

| Entity | Essential state | Access pattern |
| --- | --- | --- |
| Partition | Key, mode, ring cursor and phase, turn, provider next slot, in-flight and unstarted counts, normalized start interval, maximum leased and unstarted reservations, coordinator owner/expiry/fence, pending count | One short lock per strict claim; indexed lookup by key |
| User queue | Partition/user key, FIFO sequence allocator, head ID and readiness, weight, quantum, deficit, ring membership, pending count, optional queue hold | Stable ring traversal and direct queue lookup |
| User rate | Configured scope key, policy version, next allowed slot | Direct lookup and lock across providers |
| Job | Stable ID, partition/user, FIFO sequence, positive cost, versioned payload or reference, state, readiness/deadline, attempt, cancellation request, job lease token/expiry and unstarted handoff deadline, correlation and lineage | Unique ID and FIFO sequence; partial indexes for active heads, expiry, and leased work |
| Capacity | Exact global pending count/limit and provider/user counters | Transactional quota updates |
| Outbox and audit | Stable delivery ID, transition version, event type/body, publication state, actor/reason | Unpublished backlog and scoped history |

Unique keys cover the logical `job_id` and `(partition, effective_user,
user_sequence)`. `job_id` must have a documented uniqueness scope; using a
globally unique ID simplifies integration. State-specific checks prevent a
pending job from carrying a live lease, negative counters or deficits, invalid
costs, and invalid deadlines. Head metadata is denormalized only when updated
atomically with the underlying job transition. Bounded reconciliation verifies
it against the lowest active FIFO sequence.
The implemented [queue reconciliation check](decisions/operations.md#decision-0052)
compares one queue's stored head and pending count against a capped sample of
active jobs in one database snapshot. It reports an incomplete count when the
sample budget is exhausted. The
[partition reconciliation check](decisions/operations.md#decision-0055)
compares one partition's pending, in-flight, and unstarted counters with a
capped active-job sample. The [global capacity check](decisions/operations.md#decision-0056)
compares the singleton pending count with active jobs across partitions.
The [scoped head repair](decisions/operations.md#decision-0053) now corrects one
queue's stored head after a bounded exact count confirms that its pending
counter is sound. It resets WDRR credit and audits the change.
The [scoped counter repair](decisions/operations.md#decision-0057) corrects one
partition's pending and lease counters, or global pending capacity, after an
exact bounded recount under the normal writer lock. It refuses incomplete
samples or counts exceeding current limits and audits before/after values in
the correction transaction.
The [atomic user-queue repair](decisions/operations.md#decision-0058) now corrects
one FIFO head and pending count together after an exact bounded recount under
partition and queue locks. Head changes reset WDRR credit; counter-only changes
preserve it. Partition and global counters require separate repair commands.

Lock-free recovery discovery compares deadlines against PostgreSQL statement
time to permit index range scans. Writers revalidate against fresh database
time under the required locks.

Use partial indexes for active heads, expired jobs, expired leases, and outbox
backlog. The ring query must touch active queue rows rather than scan all known
users or all jobs. Validate ring/index choices with `EXPLAIN (ANALYZE, BUFFERS)`
under sparse and dense active sets. Avoid partitioning job tables until measured
vacuum, retention, or index pressure makes it useful.
The [synthetic query-plan fixture](../crates/wdrr-scheduler-postgres/benchmarks/README.md)
captures current admission and inspection reads and a candidate ring lookup.
Its first sparse run exposed a global-ring index scan over inactive rows.
[Decision 0027](decisions/postgres.md#decision-0027) scopes ring-position
uniqueness to each partition and implements a fenced, bounded preparation
walk; the measured lookup now selects the partial active-ring index. Validate
the eventual claim query under representative workloads before relying on
this plan for production sizing.

## Admission

Applications call an idempotent admission API with `job_id`, partition,
effective user, original user when relevant, application reference, positive
cost, versioned payload or durable reference, business `expires_at`, and trace
correlation. Admission validates provider, payload size/version, user policy,
deadline, and pending quotas.

One short PostgreSQL transaction checks an existing job ID first and returns
the same logical outcome for a retry. For a new job it locks global capacity,
the partition, and the user queue in the documented order, allocates the next
FIFO sequence, inserts the job, increments exact pending counters, and updates
the head if the queue was empty. A new active queue joins the ring at its tail
with bounded initial deficit. Commit precedes any optional wake-up hint.

The [admission repository boundary](decisions/contracts.md#decision-0011)
distinguishes a newly accepted job, an identical retained retry, and a
conflicting reuse of a job ID. A connection failure near commit may leave the
result uncertain; the application retries with the same ID to resolve it.

Application state and scheduler state may live in different databases. Their
acceptance cannot be made one local transaction; integration must use a stable
job ID and an application-side retry/outbox so a failure between domain
acceptance and scheduler admission can be repaired.

The first adapter implements this admission path against explicitly
provisioned capacity and partition rows. It checks active mode, cost, inline
payload size, deadline, and global/partition/user pending quotas. New deadlines must fit
UTC years 0001–9999. The adapter samples database time again after acquiring
the queue lock to reject expired work and set initial readiness. It checks
expiry again after the final capacity write. A duplicate,
refusal or pre-commit failure finishes rollback before returning or retrying
so the global capacity lock is available to other partitions. User-policy
checks, configuration mutation, and lifecycle transitions remain
Milestone 2 or later work.

The PostgreSQL adapter now provides [create-only partition
provisioning](decisions/postgres.md#decision-0024) with explicit validated
limits and a transactional audit entry. On creation both initial start
intervals must yield slots within UTC years 0001–9999 at PostgreSQL insertion
time. Invalid intervals roll back the partition before audit. A matching
retry leaves existing runtime state intact. Attempt start checks the slots
again at the actual authorization time.
[Global capacity provisioning](decisions/postgres.md#decision-0025)
now creates the singleton limit with a global audit entry and the same
create-only retry behavior. Authenticated policy changes remain separate work.

## WDRR claim policy

[0085](decisions/delivery.md#decision-0085) now implements a test-only comparison
of durable claims with an independent finite-FIFO oracle, checking job order,
heads, credit, funded visits and counters. Integrated cases cover blockers,
coordinator contention/takeover, provider capacity/rate and cross-provider shared
user-rate authorization. Seeded unequal FIFO scenarios reuse the oracle; real
channel-gated ClaimWorker futures verify capacity, FIFO and progress with
out-of-order completion. Larger 8- and 32-user draining rings also compare
exact claim traces across scan budgets. Repeated drain/refill waves check
empty-queue reactivation, continuing FIFO sequences and persisted weights.
Concurrent admissions and gated workers also validate appends behind a leased
head, new-user arrival and drained-user refill during completion, preserving
FIFO and exact counters across scan budgets. Same-queue final completion and
successor admission are also checked in both ordered boundary controls and
concurrent polling, preserving the next head and progress. A separate bounded
producer/worker workload compares sparse/dense active subsets, sampled committed
invariants, operation latency, pool occupancy and lock observations; its
[startup and measurement limits](../crates/wdrr-scheduler-runtime/benchmarks/dispatch_load.md)
remain distinct from production acceptance. Configurable repeated trials now
alternate sparse/dense order in fresh databases and label each trial separately;
percentiles remain individual observations rather than pooled statistics.
Registered-queue cardinality is separately bounded and configurable; fixed-demand
comparisons verify complete inactive queue metadata stays unchanged, with setup
and observer overhead explicitly reported. The [synthetic baseline](../crates/wdrr-scheduler-runtime/benchmarks/README.md)
separates whole claim search from individual dispatch opportunities. It selects
no production SLO or new runtime scheduling behavior.

Each queue has a bounded positive weight and quantum, and each job has a
bounded positive cost. Quantum is a policy function of weight and a base
quantum. The [initial core contract](decisions/contracts.md#decision-0005) uses
`base_quantum × weight`. The maximum deficit must cover both the maximum
quantum and maximum admitted job cost; otherwise a large head could remain
impossible to schedule.

A WDRR *visit* adds quantum once to an eligible queue's deficit, capped at the
configured maximum. A committed claim subtracts head cost. If deficit
still covers the next head and that queue is otherwise eligible, the cursor
may remain on that queue for its next provider opportunity. Otherwise the
cursor advances to the next queue. This retained-cursor rule is necessary for
weight two to provide roughly twice the opportunities of weight one when costs
are equal and both queues remain backlogged. The durable visit phase prevents
adding quantum twice while the cursor is retained.

The [pure decision engine](decisions/contracts.md#decision-0020) implements these
queue-local credit transitions and deterministic reference scenarios. Its
`Affordable` result is not a durable claim or provider-call authorization.

[Deadline-aware preparation](decisions/postgres.md#decision-0115) and claim
require an active FIFO head whose `ready_at` has arrived and whose queue is
not held. The time left before expiry must exceed the combined handoff,
handler and safety budgets. Claim also requires provider capacity and
available provider and user rate slots. A stale candidate leaves the cursor
unchanged. When a current funded head loses its user slot, claim ends its
visit and advances the cursor under the final coordinator fence. The queue
keeps its deficit and no capacity or rate is charged. Traversal resumes at
that saved position even if the slot reopens immediately. An initial shared
interval mismatch refuses only an otherwise claimable head. Later explicit
policy versions override the partition default.
Attempt start rechecks and charges both rates, then
rechecks the handoff, lease and business deadlines before commit. A leased or
retry-waiting head makes that user queue ineligible until completion/recovery
or retry readiness. [Due retry resumption](decisions/postgres.md#decision-0063) now
accepts `retry_wait` heads directly in preparation and fenced claim once
`ready_at` is reached, without a separate promotion transaction. The accepted
[work-conserving policy](decisions/contracts.md#decision-0013) skips a
temporarily ineligible user without adding quantum or consuming a provider
slot, retains only bounded residual credit, and resumes at other ready users.
An empty queue resets its deficit and rejoins at a fresh tail position on new work.
Preparation and claim persist the inclusive tail at turn entry.
The pre-release schema defines the cursor and boundary together. Both must
be absent or both present with the cursor at or below the boundary.
The baseline names the original concurrency and payload constraints so
later migrations can replace them regardless of SQL identifier quoting.
Recreate disposable development databases that used the earlier baseline. See the
[migration guide](../.github/agent-guides/migrations.md). New positions
wait for the next turn, including across coordinator changes. When a wrap
exposes new positions after a blocked lap, preparation can visit them within
the remaining budget. Otherwise it returns `Continue` after a blocked lap.
Unchanged credit requires no write. Ready heads that need more credit can
earn it across laps within the visit budget.

The [bounded runtime dispatch step](decisions/runtime.md#decision-0045) now joins
lease acquisition, ring preparation, and one claim. It returns an explicit
continuation when the visit budget ends or a provisional candidate changes;
the [sequential partition runner](decisions/runtime.md#decision-0046) now
polls this step with one ready worker lane. The opt-in
[bounded lane pool](decisions/delivery.md#decision-0087) supervises a fixed
collection of these lanes, validates every lane before starting either pool
entry point, stops siblings after errors, and drains running workers.
Under [0118](decisions/runtime.md#decision-0118), an unavailable worker write
pauses just that lane for the configured retry delay. The lane reports the
failure through opt-in tracing and resumes dispatch with a fresh token.
It never repeats the claim or handler on its own. The application must also
run recovery for any outstanding leases. Permanent worker errors still
stop the pool.
Core `ClaimTiming` checks the configured handoff and execution policy together.
Requirements round up to microseconds and lease durations round down. Each
lane validates that pairing before any token generation or coordinator
acquisition. Both preparation and claim receive the same validated budget.
A local per-partition mutex serializes each pool's dispatch steps through claim;
it ends before worker execution. A queued lane rechecks shutdown after
acquiring the mutex, before generating a token or acquiring coordinator
authority. The mutex reduces local `SKIP LOCKED` contention without granting
scheduling authority or replacing durable locks and fences.
The coordinator follows a bounded ring walk after the persisted cursor.
[Bounded wake advice](decisions/runtime.md#decision-0103) now provides database-time
readiness/shared-slot observations through an independent read-only port. Opt-in
runner/pool entry points can shorten idle, rate-blocked or configured continuation
pauses while preserving each original polling deadline. Earlier continuations
remain prompt; incomplete/error hints fall back to polling. Legacy entry points
retain configured polling. Advice never selects a job or grants execution authority.
Each lane checks external and sibling shutdown directly when dispatch
returns, before either executing a claim or reading a hint. A hint received
at or after its read deadline cannot shorten the polling interval. Runtime
timeouts check the budget before each poll of the operation. A single
synchronous poll can still run to completion. On shutdown the runner
[declines the unstarted handoff](decisions/lifecycle.md#decision-0054) before exiting.
If a batch finds no claimable queue, it persists its traversal position or
continues promptly in later batches; exhausting a
fixed scan bound alone never means idle. While provider-wide rate or
concurrency blocks starts, the coordinator may perform bounded authoritative
preparation for the next candidate, including one quantum per ready visit,
but must revalidate it at the actual claim and attempt start, and cannot build
unlimited credit.
Redis may supply wake hints but cannot reorder the strict cursor or suppress
the periodic authoritative PostgreSQL walk.
The bounded [PostgreSQL preparation walk](decisions/postgres.md#decision-0027)
persists cursor, turn, and queue visit credit under the coordinator fence. It
returns a provisional candidate. The separate
[claim transaction](decisions/postgres.md#decision-0028) revalidates that candidate,
debits credit, reserves provider capacity, and creates an unstarted lease.
The separate [attempt-start transaction](decisions/postgres.md#decision-0029) checks
the live lease and charges both rate slots before returning a handler input.

Exact long-run weighted share is conditional: queues must stay backlogged and
eligible, and costs and caps must allow dispatch. One in-flight head per queue
and slow handlers may constrain a high-weight user's achievable throughput.
This is visible in queue eligibility and claim metrics rather than silently
reported as a fairness violation.

## Claim transaction and lock order

Use short `READ COMMITTED` transactions and PostgreSQL server time. Bounded
preparation locks the partition with `FOR UPDATE SKIP LOCKED`, verifies the
coordinator lease/fence, and persists cursor, turn, and funded visit credit.
It returns a provisional head. Each claim attempt explicitly begins at
`READ COMMITTED`, preserving the application's session default. It locks the
partition again, then any shared user-rate row, the selected queue, and its
FIFO head. Under those locks it revalidates mode, coordinator authority,
rate opportunity, capacity, readiness, deadline, cost, and head identity.
Preparation and claim each check the first active sequence through the FIFO
index. A mismatch with the stored head refuses the transition. Preparation
awaits rollback on every refusal or error, releasing locks and discarding
earlier credit changes before the next attempt. With the
partition locked, preparation checks for an outstanding FIFO lease while
locking the queue. After acquiring the queue it checks the scoped user
rate without locking. For a leased FIFO or a closed slot, it verifies the
sequence without locking the job so a late renewal cannot stall other users.
An open slot is provisional. For a prospective candidate it
locks the first active job and samples database time to check readiness and the full
claim window before funding a visit. Preparation explicitly uses
`READ COMMITTED` and then reads the scoped rate without locking in a
separate statement. It compares the slot with that same post-lock time,
including peer starts committed by then. If repair exposes an earlier pending
job ahead of an outstanding lease, preparation skips that FIFO. A partial
unique index prevents a second lease until the first one is released.
The [upgrade preflight](operations/recover-workers.md#duplicate-fifo-leases-before-upgrade)
requires bounded queue repair before recovery if a leased FIFO's stored
head or count contradicts the first two active rows and the lease. This
check also runs when the unique index exists. Before relying on that index the
preflight verifies its table, validity, uniqueness, keys and leased-state
predicate. A conflicting object or a missing index after SQLx recorded its
creation blocks startup migration. Startup also requires every table whose
creating migration succeeded and the jobs table after any successful
migration history. These must be permanent tables. Once their migrations
succeed, startup checks the terminal timestamp and reporting capture
triggers and the reporting state row. Constraints keep operational
timestamps within the database driver's finite decoding range. The library holds SQLx's migration
advisory lock from before the preflight through migration so concurrent
replicas observe consistent schema and history. SQLx history and visible
scheduler tables must resolve in the current migration schema. A shadowing
temporary table or a fallback to another installation blocks startup.
Duplicate leases require a fenced drain before index creation.

The preflight verifies any existing handoff marker column and check
constraint. Both must exist once SQLx records their migration. A forward
migration checks the installed definitions and backfills any unmarked,
unstarted leases with earlier active work or a qualifying head repair
since claim. A preinstalled constraint alone cannot certify that backfill.
After the last blocking lock, claim samples database time again for the
coordinator lease, rate slots, FIFO readiness, deadline budget and new lease
timestamps. The final reservation must still have a live handoff and
sufficient business time after the write. Cursor writes also recheck
the coordinator deadline before returning success.

An absent tenant or namespace rate row leaves its key unlocked. In that
case claim sets a savepoint before locking the queue and job. After sampling
the clock it checks the key again in a separate, non-locking statement so
the snapshot includes peer starts committed by the sampled time. If the row
appeared, claim rolls back to the savepoint, keeps the partition lock and
locks the rate row before reacquiring the queue and job. It samples time
again and validates the newly locked state. This sequence can restart once
within the claim transaction. A still-absent key remains uncharged until
attempt start, which serializes competing first starts.

The claim transaction commits only when it creates a lease or advances the
cursor under the fence after losing a user rate slot. For every other
outcome or pre-commit error it waits for the outer transaction to roll back.
Rolling back to a savepoint leaves the partition locked, so the outer
rollback must finish before retry backoff. Successful rollback preserves the
original error for retry classification. If rollback fails, claim returns
`Unavailable` without retrying.

For an eligible head, the transaction subtracts cost, moves or retains the
cursor, increments the provider in-flight and unstarted reservations,
creates a unique job lease token with a bounded deadline, and commits.
Claim leaves user and provider start-rate slots unchanged. Fenced attempt
start checks and advances both. Claim performs no provider call, cache
request, identity lookup, or external publish while holding locks.
The bound and recovery policy
for unstarted leases follows the accepted
[bounded handoff policy](decisions/contracts.md#decision-0017): a ready
worker, a cap on unstarted claims, a short nonrenewable handoff deadline, and
fenced decline/refund if attempt start cannot proceed. Milestone 0 still must
choose and validate operational ranges before deployment. The
[handoff limits value contract](decisions/contracts.md#decision-0018) checks
the cap and initial lease budget only; it does not enforce a runtime deadline.

All paths that update multiple entities follow one documented lock order:
global capacity when needed, partition, scoped user-rate row when needed,
user queue, then job. Paths starting with a job ID may read its immutable
partition/user keys without a lock, acquire locks in order, and revalidate.
Deadlocks and serialization conflicts require bounded jittered retry. The explicit
[admission integration](decisions/retries.md#decision-0090) retries only
known transaction-abort SQLSTATEs under explicit policy. The implemented
[fenced dispatch extension](decisions/retries.md#decision-0091) covers
coordinator, preparation and claim with original-input revalidation; other durable
writers remain pending integration. Connection errors and unknown commit outcomes do not
authorize an automatic retry. The
claim algorithm and coordinator lease can share the partition row; there is
no need for a second independent leader service.

The initial smooth rate model uses next-allowed timestamps with one-slot
spacing. A successful attempt start advances each configured slot from
`max(database_now, next_allowed_at)` by a ceiling-rounded interval. A
configuration change must not create an accidental catch-up burst. Provider
in-flight counts *leased reservations*, including the interval before the
worker marks an external attempt started; every lease exit decrements it once.
The [attempt-start adapter](decisions/postgres.md#decision-0029) now records the
marker and advances both rate clocks. Prompt prestart decline releases the
claim without charging either rate clock. Successful completion now releases
capacity and records an outbox event; other lifecycle outcomes remain open.

## Worker lifecycle and failure recovery

```mermaid
stateDiagram-v2
    state "Pending" as Pending
    state "Leased, before attempt start" as Claimed
    state "Leased, attempt started" as Started
    state "Waiting to retry" as RetryWait
    state "Terminal" as Terminal

    [*] --> Pending: Admission
    Pending --> Claimed: Fenced claim
    RetryWait --> Claimed: Ready retry, fenced claim
    Claimed --> Started: Commit attempt start
    Claimed --> Pending: Decline or recover expired handoff
    Started --> RetryWait: Live retry or eligible expired-lease recovery
    Pending --> Terminal: Cancel or expire
    RetryWait --> Terminal: Cancel or expire
    Claimed --> Terminal: Cancel or lease-safe terminal recovery
    Started --> Terminal: Fenced outcome or terminal recovery
```

Both leased phases use the stored `leased` state. The attempt-start marker
distinguishes them. A handler timeout leaves the started lease in place.
Cancellation of a started attempt records a request, and the current lease
and recovery rules determine the terminal outcome.

The [application handler boundary](decisions/contracts.md#decision-0007)
separates the provider attempt result from the scheduler's durable outcome.
The [claim/attempt contract](decisions/contracts.md#decision-0019)
distinguishes the unstarted `ClaimedJob` from the `StartedAttempt` passed to
the handler. The worker receives a job lease and token. Immediately before an
external call, it performs a short fenced transaction to check cancellation
and deadline, validate its lease and current provider/user rate policy,
advance both rate slots, increment `previous_attempts`, and record attempt start.
Before either charge, it calculates both slots from the actual start anchor
and any later retained slot. A result outside UTC years 0001–9999 returns
`AttemptStartError::RateSlotOutOfRange` and rolls back the marker and both
charges. The unstarted claim remains recoverable through handoff expiry.
Only a successful commit authorizes the handler. The outer
handler timeout is shorter than the lease duration; renewal is bounded by a
maximum lease lifetime. Claim caps both the initial duration and the maximum
lifetime at the remaining business window before adding them to database
time. Renewal filters on leased state, owner and token
before locking the job. It checks authority and deadlines under the lock
and caps the extension at the remaining lifetime and business window
before timestamp addition. The previous lease must still be live after
the renewal write. The repository completes rollback before reporting an
unchanged or refused renewal. The
[execution timing contract](decisions/contracts.md#decision-0010) validates this
ordering without choosing numeric defaults; the single-claim
[runtime worker](decisions/runtime.md#decision-0044) enforces the handler timeout,
while PostgreSQL uses database time for deadlines. The application handler
should pass `job_id` as a provider idempotency key when supported. The implemented
[worker handoff retry extension](decisions/retries.md#decision-0092) repeats
only confirmed-aborted start, decline or renewal transactions under explicit
limits, retaining original tokens and durable timing/rate checks. Unknown commit
results never authorize a handler replay.
Applications own provider-client timeouts and their interpretation inside
`JobHandler`, returning generic success/retryable/terminal outcomes. The worker's
`ExecutionTiming::handler_timeout` bounds how long it awaits the entire handler
future; it does not inspect a provider timeout. A caught application timeout may
resolve through the ordinary fenced outcome path. Missing handler results keep
the started lease for safe recovery. A runner requires the worker timeout
to equal the timeout used to budget its claim. Pools validate every lane
before generating tokens or acquiring any coordinator lease.

Completion, retry, cancellation, expiry, and lease recovery are idempotent
fenced transitions. A worker can replay a terminal receipt only when both
the terminal outcome and the stored attempt number match. A late result
from an earlier attempt returns a stale lease. The implemented
[worker outcome retry extension](decisions/retries.md#decision-0093)
adds explicit known-abort transaction retry without replaying handlers, event
encoding or application delay selection; unknown commit outcomes remain errors.
Normally the job remains the queue head while leased or waiting to
retry. If repair restores an earlier active head, the displaced lease cannot
start a new call. Both head and queue repair mark any displaced unstarted
handoff in `scheduler_jobs.handoff_displaced` when they reset the visit.
The marker survives cancellation or expiry of the earlier head. A matching
unstarted claim receives `AttemptStartBlock::DisplacedHandoff`. Attempt
start and decline await rollback on refusals and pre-commit errors. This
releases the locks before the next dispatch or retry. The worker can decline
immediately and release both reservations without calling the handler. A
cancellation request keeps the lease for terminal recovery. A stale token
cannot authorize decline. The original token still fences decline,
already-started outcomes and recovery. These transitions, immediate
cancellation and individual expiry check the first two active sequences
under the queue lock.
Claim checks for an active successor before debiting credit, even if that
successor is not ready. Attempt start repeats the FIFO check before
charging either rate. Known sequences must precede the next allocation.
Gaps before the second active job reduce the maximum possible count.
A single active row requires a count of one. A lease
outside the two sampled rows proves at least three jobs are active. Both preflight and
release reject a count below the number of distinct known jobs, including
a separate displaced lease when cancelling or expiring a pending job. A complete
recount remains the responsibility of bounded queue repair. Claim requires
room for another attempt and a terminal transition. Decline and retry
also reserve the final lifecycle version for terminal settlement.
Live completion,
retry, cancellation, individual expiry and per-lease recovery await
rollback on refusals, receipt replays and pre-commit errors before another
operation can need the capacity or partition lock.
Retry or decline keeps the displaced job in place. Decline records its
entire refund as truncated even if the job is back at the head. Releasing
the handoff clears the marker so a new claim owns its own debit.
A terminal transition preserves a restored earlier head or advances a
terminalized head to its first active successor,
updates quota and in-flight counters exactly once, and inserts the lifecycle
event in the outbox in the same transaction. Transient failure keeps the same
head with bounded jittered backoff. The current
[retry value contract](decisions/contracts.md#decision-0006) only bounds the
number of attempts, including the first; timing, jitter, and failure
classification remain application decisions. The implemented core
[backoff helper](decisions/lifecycle.md#decision-0089) provides explicit capped
exponential equal jitter without deployment defaults or hidden randomness. Its
opt-in live-worker decisions adapter delegates event encoding and uses an
application-owned jitter source; durable retry validation remains authoritative. Business expiry is checked at
admission, claim, immediately before the provider call, and by a
[bounded unleased-job reaper](decisions/lifecycle.md#decision-0036). Leased expiry needs
separate recovery because an external result may be uncertain.
The [started-lease retry recovery slice](decisions/lifecycle.md#decision-0037)
releases an expired attempt's permit and retains the FIFO head when a caller's
positive retry delay fits before the deadline and the attempt budget permits
another start. The [exhausted-lease recovery slice](decisions/lifecycle.md#decision-0038)
terminalizes an expired started lease when its attempt budget is spent. The
[insufficient-window recovery slice](decisions/lifecycle.md#decision-0048)
terminalizes an expired started lease with remaining budget when the chosen
retry delay cannot fit before its business deadline. Compare the remaining
window with the delay before computing readiness, so even the maximum
signed microsecond delay can be classified without timestamp overflow. The
[leased-deadline expiry slice](decisions/lifecycle.md#decision-0039) terminalizes a
job only after both its business deadline and worker lease have elapsed.
The [application cancellation slice](decisions/lifecycle.md#decision-0040)
terminalizes unleased jobs and records a durable request for leased jobs;
the [leased cancellation reaper](decisions/lifecycle.md#decision-0041)
terminalizes requested jobs after the worker lease expires, even when their
business deadline has elapsed.
The [continuous recovery runner](decisions/runtime.md#decision-0047) now polls
these bounded reapers. Each PostgreSQL transaction owns its eligibility,
lease fence, counters, and outbox transition. Expired handoff release and
started-lease retry check database time again after the audit write. If
the business deadline has passed, the transaction rolls back and preserves
the lease for terminal expiry.

The [worker retry slice](decisions/lifecycle.md#decision-0042) releases a live started lease
after a retryable result while retaining the head and pending quota.
The [single-claim runtime worker](decisions/runtime.md#decision-0044) calls the
handler only after durable attempt start and routes its result through the
fenced completion or retry adapters. A timeout leaves the lease to recovery.

| Failure point | Durable outcome |
| --- | --- |
| Repeated admission after commit | Existing `job_id` returns without another FIFO position or quota charge |
| Worker dies before attempt marker | Handoff reaper fences the token, releases reservations once, restores the pending head, and refunds bounded WDRR cost; no start-rate slot was charged |
| Worker dies after attempt-marker commit but before network call | Lease reaper treats the attempt as uncertain; a start-rate slot may be lost |
| Worker dies after attempt marker | External result is uncertain; retry or terminal policy applies and the attempt is counted |
| Former worker completes after takeover | Old job lease token is rejected |
| Coordinator loses its partition lease | Its next claim fails the fence check; existing worker leases remain valid |
| Publisher fails after terminal commit | Outbox row remains unpublished and is retried with the same delivery ID |
| Cache or notification is lost | PostgreSQL polling and authoritative ring walk continue |
| PostgreSQL is unavailable | No new provider call may start; resume from durable state after recovery |

Where an external provider cannot deduplicate, duplicate-call risk remains
after an uncertain attempt. The application must document its reconciliation
policy. Bounded maintenance jobs recover expired leases, advance expired
heads, verify head/counter drift, and retry outbox publication. Repairs are
scoped and repeatable; no unbounded full-table repair runs in the claim path.

The [application and partition expiry commands](decisions/lifecycle.md#decision-0059)
now enforce a persisted deadline for one job or a bounded set of due jobs in
one partition. Both record the caller's actor and reason and share the reaper's
atomic FIFO, counter, and outbox transition. Leased work remains with lease-safe
recovery; a partition pass commits each job independently.

## Application lifecycle and optional enhancements

Applications own business deadlines and may issue supported idempotent `cancel`
and `expire` commands. The scheduler independently enforces persisted deadlines,
so missed application automation cannot leave work claimable past expiry.
Commands carry stable job identity and authenticated actor/reason through the
supported interfaces. Queue hold/release remains an implemented audited control
that preserves FIFO, pending quota, and existing leases.

Under [0083](decisions/lifecycle.md#decision-0083), retention and safe
cleanup/scrubbing are required maintenance. The bounded payload-scrubbing
capability is now implemented under [0084](decisions/lifecycle.md#decision-0084).
Application policies must define eligibility/windows for terminal data, payloads,
published delivery history, and audit treatment; bounded maintenance must preserve
active/leased work, unpublished intent, and required idempotency/reconciliation
records. Business-deadline expiry remains a separate active lifecycle operation.
[0084](decisions/lifecycle.md#decision-0084) provides opt-in global bounded passes
and a stoppable runtime with separate application-configured terminal-payload and
published-body windows. Identity, immutable/lifecycle metadata, delivery history
and audit remain indefinitely. SHA-256 content comparison explicitly replaces
byte comparison only after terminal payload scrubbing. Indexed candidate prefixes
and independent timestamp/ID cursors prevent blocked/locked prefixes from starving
later records. Each continuation retains the database time of the first
page. A fixed age boundary lets the sweep finish and revisit skipped records
even as new rows become eligible. Before acquiring a connection, the adapter
checks that both cursor timestamps have whole-microsecond precision, fit
Chrono and PostgreSQL, and leave a representable sweep cutoff after window
subtraction. It returns `InvalidCursor` on failure. Each scrub and its audit
commit atomically.
No scheduling counters, leases, credit or rates change. A database trigger records
terminal time for legacy writers and conservatively anchors old terminal rows at
migration time. No HTTP route, default TTL, physical row deletion or external-object
erasure is added. Upgrade admission readers before enabling maintenance; see the
[retention runbook](operations/retention.md). Representative maintenance load and
storage/vacuum validation remain required before cutover.

The retention capability now includes a configurable synthetic off/on comparison
of concurrent admission, cancellation, admission retries, publication and bounded
maintenance. The [harness and captures](../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md)
report operation latency, scrub accounting, WAL and relation size with protected
state/history/idempotency checks. These observations under
[0084](decisions/lifecycle.md#decision-0084) do not select production SLOs or replace
representative maintenance-under-load cutover acceptance.
The test-only extension adds deterministic entropy modes, alternating repeated
trials, paced/settling runs, actual SQLx acquisition observations, bounded sampled
PostgreSQL lock ages and a dropped-future restart under concurrent writes.
Dead-tuple/vacuum statistics are lagging estimates; sampled waits are lower bounds
on observed episodes, not exact per-query or global totals. Production ports,
policy defaults and dependency boundaries are unchanged.

Individual-job quarantine/sideline and successor release remain optional future
enhancements. If selected, sideline would remove a job from active FIFO/quota
with audit/outbox, and release would admit a linked successor at the tail.
Started work would retain external-result uncertainty. Existing queue hold/release
is independent of that optional capability. Applications own business-data
retention policy; scheduler cleanup must respect the promised deduplication
horizon and publication/history relationships. No supported API may raw-delete
active or leased work.

For cancellation, the implemented
[prompt unstarted transition](decisions/lifecycle.md#decision-0050) terminalizes
a claimed job if no attempt marker has committed. A started lease still receives
a durable request and retains its reservation until the live worker
[acknowledges it](decisions/lifecycle.md#decision-0051) after a
non-success result or the lease-safe reaper runs. A confirmed success remains
a success and the earlier request remains audited.

## Integration, cache, and operations

The core exposes a transport-neutral transactional outbox. The
[publisher boundary](decisions/contracts.md#decision-0008) carries stable delivery
IDs and opaque versioned event bodies. An application-supplied
`OutboxPublisher` sends outside the database transaction. After transport
acceptance, a separate durable step marks publication; uncertain deliveries
retry with the same ID, and consumers apply events idempotently. A terminal
completion repository validates new event bodies against the configured
[outbox size limit](decisions/contracts.md#decision-0009) before insertion;
already committed events remain publishable if the limit changes. The scheduler
uses PostgreSQL polling and may use `NOTIFY` or another best-effort wake-up
mechanism; a wake-up is never a work
record. The [outbox dispatch adapter](decisions/lifecycle.md#decision-0035)
uses a database claim lease and generation fence so transport calls happen
outside transactions and stale publishers cannot acknowledge newer claims.
Acknowledgement skips already stale receipts before taking a row lock.
Each attempt, including a known-abort retry, rechecks generation, publication
state and live expiry after acquiring the lock.
[Next eligibility](decisions/lifecycle.md#decision-0116) orders new rows by
creation and retries by claim expiry, with delivery ID breaking ties. This
lets waiting rows progress even after a retry delay longer than the lease.
The [outbox runtime](decisions/runtime.md#decision-0043) supplies a stoppable, bounded
polling loop with caller-configured delays and no bundled transport.
Polling delays in the runtime survive repeated false shutdown signals.
A true signal or closed sender interrupts the wait.

L1 process memory may cache parsed policy and brief read results. L2 Redis may
cache versioned configuration, candidate/wake hints, and management summaries.
Cache entries are rebuilt from PostgreSQL and carry enough version/expiry data
to reject stale policy. A hint can reduce a read or wake a coordinator, but the
claim transaction rechecks authoritative state. The polling fallback must run
often enough to meet queue-age objectives if Redis is absent or stale.

Authenticated administration exposes partition mode, provider/user rates,
weights, quotas, queue heads and depth, eligibility reason, deficit, lease
owner/age, coordinator fence, retries, oldest eligible age, outbox backlog,
and reconciliation status. Mutations are audited: pause, drain, rate/weight
change, scoped cancellation, and scoped repair. Optional quarantine would require
its own audited transition if introduced. Metrics use provider
and result labels; arbitrary user IDs stay in authenticated queries and
bounded traces. Sensitive payloads and credentials stay out of logs/metrics.

The [audited pause and weight controls](decisions/operations.md#decision-0060)
now let an authorized application pause/resume an active or paused partition and
change an existing queue's weight within its current maximum. Pause retains
leases and lets started workers finish; new admission, claim, and attempt start
remain gated by durable mode. Draining partitions are refused by this control.
Weight updates preserve earned credit and funded visits, applying the new quantum
at the next unfunded eligible visit. Both mutations audit before/after values
atomically. The [authenticated partition router](decisions/management.md#decision-0071)
exposes these setters alongside the audited drain, rate, and capacity controls
described below. Controls and repairs finish their transactions before
returning, including when a command is refused or already satisfied.
This releases row locks for immediate dispatch and other writers.

The current [inspection slice](decisions/postgres.md#decision-0022) provides bounded
PostgreSQL partition pages and direct queue-head reads through a read-only
port. It reports stored state and flags a missing or terminal head as
inconsistent. Application-authorized partition HTTP reads are provided by 0071;
bounded partition eligibility diagnostics are defined in
[0079](decisions/operations.md#decision-0079). Administrative
adapters are exposed separately from this read-only port.

The [job and delivery inspection ports](decisions/operations.md#decision-0061)
now expose a job's stored lifecycle and lease metadata and bounded per-job outbox
history. Reads return neither payload bodies nor mutation tokens, use one
statement snapshot per call, and work with read-only database transactions.
Delivery pages use transition-version continuation and a 1–100 limit. Publication
and claim states are observations at database time; they never authorize a
provider call or outbox acknowledgement. Scoped job/delivery HTTP routes are now
provided by 0072; applications must still authorize direct job-ID-only port access.

The [bounded outbox backlog diagnostics](decisions/operations.md#decision-0062)
now add global unpublished pages ordered by creation timestamp and delivery ID,
plus a capped health sample of the oldest unpublished prefix. Health reports
completeness and [four sample counts](decisions/operations.md#decision-0117).
Live claims take precedence over exhausted generations. For other rows the
dispatcher cutoff separates ready deliveries from those not yet eligible.
The four counts sum to the sample size. Incomplete
samples cannot establish a global total or publisher idleness. Both ports use
statement snapshots and the existing backlog index without claiming deliveries.

The [queue dispatch diagnostic snapshot](decisions/operations.md#decision-0064)
now combines the stored queue/head, partition ceilings, and resolved shared
user-rate state in one read-only statement. It reports simultaneous observed
blockers, timing, and credit metadata without granting credit or authorizing a
claim. No blockers does not establish coordinator/cursor authority or sufficient
execution budget. The partition router exposes this snapshot under 0071; broader
eligibility counts in [0079](decisions/operations.md#decision-0079) include
explicit sample completeness. The `head_leased` blocker covers any
outstanding lease in the FIFO, even a later job behind a restored head.
The reported head retains its own state. Neither eligibility counts nor
timed wake hints treat this FIFO as available until release.

The [provider start-rate control](decisions/operations.md#decision-0065) now
updates one partition's interval with a durable version and atomic before/after
audit. It preserves both the committed next slot and the last-start-plus-new-
interval bound, including across repeated changes and downtime. Successful
attempt start persists its rate anchor, with a compatibility trigger for older
writers. A separate point inspection exposes the stored policy. This rate command
preserves concurrency,
user rates, permits, and FIFO state. Concurrency updates are provided separately
by 0067. The partition router exposes these controls under 0071; user-rate
mutation is provided by 0102 at provider, tenant and namespace scope with
independent authorization. Provider and shared-user setters check retained and
calculated timestamps against the audit export range of UTC years 0001–9999
before changing policy, version or audit.

The [partition operational controls](decisions/operations.md#decision-0067)
now add audited drain/resume and versioned provider concurrency updates. Drain
rejects new admission while existing FIFO work, retries, and reserved attempts
continue through normal fences and rate checks. Pause/resume still refuses
draining; stopping drain cannot resume a paused partition. Empty partitions
remain draining until an explicit resume. Legacy dispatch writers block drain
progress until upgraded.

Concurrency decreases preserve all existing reservations, even above the new
ceiling; new claims wait until usage falls below it. The unchanged unstarted cap
is the minimum permitted concurrency setting. A read-only inspection port reports
limits, counts, and policy version. Counter repair still conservatively refuses
counts above policy limits. Neither control changes rate slots or worker timing.
The partition router exposes these controls under 0071; independently authorized
user-rate mutation is provided by 0102. Unstarted-cap mutation is implemented
separately by 0068.

[Audited unstarted capacity control](decisions/operations.md#decision-0068) now
versions and audits handoff-cap changes under the partition lock. It refuses a
cap above current concurrency or below current unstarted reservations, preserving
all existing leases. Read-only inspection exposes the policy version and counts.
Claims use the smaller of caller and stored caps, including in their final
reservation update. A lower stored cap applies immediately to compatible writers;
a lower caller cap remains conservative after a stored increase until refreshed.
Older claim writers reject a mismatch and may stop until reconfigured/upgraded.
Timing, rates, FIFO, and WDRR credit are unaffected by the cap setter.

[Partition operational diagnostics](decisions/operations.md#decision-0069)
now expose point health observations and bounded active-queue pages through the
PostgreSQL inspection adapter. Health combines stored mode, counts, rate slot,
policy versions, and coordinator owner/live/expired state in one statement.
Its simultaneous partition blockers do not authorize execution, establish caller
fencing, reconcile counters, or certify that a drain has completed.
Active-queue pages include held, leased-head, and retry-wait queues with positive
stored pending counts. They use a 1–100 limit, exclusive ring-position cursor,
one lookahead, and direct stored-head lookups. A separate partial index includes
held queues without changing scheduling's active-ring predicate. Missing
partitions differ from empty pages; membership can change between pages. No
payloads or mutation tokens are returned. Management HTTP is supplied by 0071, bounded aggregate eligibility/readiness by
0079, and bounded operational metrics by 0080.

[Audited retry wake](decisions/operations.md#decision-0070) now shortens a future delay for
one unleased `retry_wait` head under partition, queue, and job locks. The command
requires the observed lifecycle transition version and refuses stale versions,
other states, non-head work, cancellation, and elapsed deadlines. It checks
the stored head against the first active sequence under the queue lock.
The original readiness must be representable in the audit and response.
A matching already-due retry is a no-op. The update and before/after audit
commit together,
with deadline checks on the write and after audit; failure rolls back readiness.
It preserves the retry state, lifecycle version, attempts, FIFO, credit, counters,
leases, and rate slots and emits no terminal outbox event. Held/paused gates
remain intact. Claims and later retry transitions advance the normal lifecycle
version, rejecting older commands. This is an application-authorized delay
override, not terminal replay or provider execution authorization.

[0071](decisions/management.md#decision-0071) implements the initial transport
slice in an optional Axum crate. Applications supply exact operation/target
Bearer authorization and the authenticated audit actor. Three read routes expose
partition health, bounded active queues, and queue dispatch; seven desired-state
setters expose pause, drain, queue hold/weight, provider spacing/concurrency, and
unstarted capacity. Mutation bodies must be bounded JSON objects. Positional
arrays, duplicate fields and attempts to override actor or scope are rejected.
Malformed percent escapes and invalid encoded UTF-8 are refused before
resolving opaque identifiers. Responses must match the authorized target
and requested filters. Page results must respect limits and advance the cursor.
The OpenAPI contract uses decimal strings for wide counters/versions/intervals,
UTC timestamps, sanitized errors, and non-cacheable responses. PostgreSQL-backed
HTTP tests verify this boundary.
Later extensions 0072–0080 add scoped job operations, global reads/repairs, and
metrics. Production identity/hosting and broader operational tooling remain
application-owned or separate work.

[0072](decisions/management.md#decision-0072) now adds opt-in job and delivery
HTTP inspection. The application authorizes the validated partition/user/job and
specific read operation before repository access. A separate scoped core port
applies all identity predicates inside PostgreSQL; it never performs a global
job lookup followed by application-side filtering. The delivery scope witness
and bounded page share one statement snapshot. Missing/wrong-scope jobs return
404, known empty history returns 200, and one lookahead determines an exact
transition-version continuation. Lease/lifecycle and delivery publication states
remain observations without payloads, mutation tokens, or execution authority.
Existing router constructors keep their partition-only requirements; `_with_jobs`
constructors explicitly inject the scoped adapter. `ManagementTarget` gains an
optional job ID, requiring pre-release literal constructors to supply it.

[0073](decisions/management.md#decision-0073) now adds opt-in audited retry wake over
HTTP. A distinct permission authorizes the exact partition/user/job before body
parsing. The scoped core command requires the inspected positive lifecycle
version, authenticated actor, and reason. PostgreSQL constrains routing discovery
and the locked job lookup to that scope, then uses the existing readiness-only
transaction. Ownership changes/disappearance return not found without version
disclosure. Matching already-due cycles are no-ops; stale versions and policy
refusals are explicit 409 responses. FIFO, credit, attempts, lifecycle version,
rates, counters, leases, held/paused gates, and outbox are preserved. The
`_with_job_controls` constructor requires scoped inspection and retry-wake
repositories. Rust checks cover inspect/wake/repeat/stale behavior and
denied/invalid requests.

[0074](decisions/management.md#decision-0074) now makes typed HTTP DTOs,
request parameters, endpoint metadata, and shared Utoipa/Axum registration the
documentation source of truth. The OpenAPI 3.1 JSON snapshot is generated
deterministically and checked for drift in CI. Public router
constructors retain their signatures, capabilities, authorization-before-body
order, and runtime semantics. `openapi_for` supplies five matching documentation
profiles; the full generated snapshot remains available through `OPENAPI`.
Utoipa dependencies stay in management. The schema now correctly permits null
queue heads for existing empty-queue responses. [0114](decisions/management.md#decision-0114)
uses Rust integration tests for live workflow assertions.

[0075](decisions/management.md#decision-0075) adds a separate opt-in HTTP
lifecycle constructor and sixth documentation profile, bringing the full API to
15 operations. Cancellation and expiry have distinct exact-target permissions
before body parsing and authoritative scope predicates at PostgreSQL discovery
and in the locked job lookup. Applications supply terminal events and outbox
limits; authenticated actors and client reason codes are audited atomically.
Cancellation terminalizes unleased/unstarted work or requests cancellation for
started leases without releasing their reservations. Expiry requires a due,
unleased job and refuses all leases. Matching repeats retain delivery identity
without new audit/events. These current-job commands have no version precondition;
existing constructors and retry-wake behavior retain their capabilities.

[0076](decisions/management.md#decision-0076) adds a standalone opt-in global
outbox HTTP router with its own authorizer and independent page/health operations.
Partition/job grants never confer global access. Bounded unpublished pages retain
paired microsecond timestamp/ID continuation without rounding. Nonzero digits
beyond six fractional places are rejected before parsing. A full-page cursor
can lead to an empty page. Bounded health observations expose sample limits and
completeness explicitly, never estimated global totals or publisher-idleness
proof. Neither read changes durable state or authorizes publication. The full
OpenAPI document includes 17 operations, while seven constructor profiles preserve
explicit capabilities. Applications choose router composition and hosting.

[0077](decisions/management.md#decision-0077) adds separate read-only and
repair-enabled queue/partition reconciliation constructors with independent
exact-scope permissions before parsing. Checks preserve bounded limit-plus-one
observations, null exact counter matches when incomplete, and decimal-string
stored counters/sequences. Repairs accept reason/budget only and recount current
jobs under normal writer locks. Actual corrections audit authenticated actor and
before/after values atomically; already-correct repeats add no audit. Incomplete
or over-policy counts are refused. Queue head/count repair follows existing credit
rules; partition repair does not change global capacity, queue state, policies,
leases, rates, jobs, or outbox. The full document now covers 21 operations and
nine constructor profiles; earlier constructors retain their capabilities.

[0078](decisions/management.md#decision-0078) adds separate read-only and
repair-enabled global capacity constructors. Independent global check/repair
permissions through `CapacityAuthorizer` precede parsing and repository access;
partition/job and outbox grants imply neither. Global repair and user-rate
reads and writes reject nonempty query strings after authorization, before
body parsing or storage access. Checks preserve bounded lookahead
and null incomplete-match semantics. Repairs recount under the singleton writer
lock and audit the authenticated actor and actual correction atomically. Repeats
add no audit; incomplete and over-policy counts are refused. Only global pending
capacity changes, preserving all other scheduling state. The full generated API
now has 23 operations and eleven profiles; existing profiles retain their routes.

[0079](decisions/operations.md#decision-0079) adds a bounded aggregate
eligibility port, one-statement PostgreSQL adapter, and standalone opt-in HTTP
router with independent exact-partition `InspectEligibility` authorization.
An ordered prefix of positive-pending queues is classified using the same
validation/blockers as point queue diagnostics. One lookahead detects incomplete
samples but is not decoded or counted. Counts may overlap across blockers.
Oldest sampled eligible readiness and age describe persisted readiness, not
continuous eligibility; incomplete samples establish neither totals nor a global
oldest head. Existing constructors retain their dependencies and capabilities.
At its introduction, this extension brought the API to 24 operations and twelve
profiles; 0102 subsequently added the shared user-rate surface. The
[operations runbooks](operations/README.md) document supported diagnosis and
recovery, including application-owned hosting and restore boundaries. Bounded
metrics are implemented by 0080; unbounded aggregate totals are outside these
observation contracts.

[0112](decisions/postgres.md#decision-0112) adds optional display aliases to
provider partitions and effective-user queues. Applications can supply aliases
during provisioning and queue-creating admission, or update them independently
with an audited storage command. Inspection returns aliases beside canonical
IDs and supports exact matches with stable ID-based continuation. Management
active-queue search stays within the authorized partition and includes active
queues only. Partition and queue searches merge bounded, indexed canonical
ID and alias matches, returning each result once in the usual page order.
Routes, scheduling authority, and metric labels use their existing
identities. [0113](decisions/management.md#decision-0113) includes HTTP alias
setters in the partition management write profiles, with exact-target
permissions and audited reasons.

[0080](decisions/runtime.md#decision-0080) adds a separately authorized
Prometheus text endpoint with fixed bounded partition aliases, stored capacity/lease
gauges, explicit sampled eligibility/outbox completeness, independent observation
timestamps, and local recovery counters. The core observation port receives only
fixed categories and returned results. Additive runtime observed entry points
preserve existing construction/behavior; telemetry never authorizes recovery.
Saturating process counters are not exact durable totals: unreturned partial
commits may be missing. Scrapes are all-or-error and omit absent oldest-age series.
No user/job identities become labels. Production crate dependencies remain
unchanged; management drill tests use runtime as a dev-dependency. The full API
now contains 31 operations and fifteen profiles, including text metrics and the
0102 shared user-rate controls. Reproducible
PostgreSQL/HTTP drills exercise takeover, stalled handoffs, uncertain provider
execution, recovery timeout/shutdown, publisher retry, and read-only state
preservation. Deployment-specific chaos/restore validation is application-owned;
0110 enumerates the implemented required controls. Decision 0106 implements
runtime histograms and OpenTelemetry/dashboard references below.

The default-disabled [runtime tracing feature](decisions/runtime.md#decision-0088) adds fixed-name
async operation spans without argument, identity, payload or error-body capture.
Applications own subscribers and exporters; span lifetime includes await time.

[0081](decisions/lifecycle.md#decision-0081) clarifies application-owned
provider timeouts and the scheduler's generic outer handler budget. The pre-release
Rust accessor/validation variant now use handler naming. Argument order, durable
budgets, timing arithmetic, HTTP contracts, and runtime semantics remain unchanged.
Application timeout classification and outer handler exhaustion have separate tests.

[0086](decisions/delivery.md#decision-0086) adds bounded concurrent resilience
fixtures for lost started workers, coordinator takeover and one named writer
connection terminated before admission commit. They verify natural lease-safe
retry, stale authority refusal, current-token completion and exact FIFO/counters/
outbox history while admissions and ClaimWorker futures progress. These are
library fixtures, not database failover, ambiguous-commit or provider cancellation
proofs; deployment resilience acceptance remains separate. A completion-specific
fixture also verifies a known pre-commit connection loss preserves the started
lease, then original-attempt completion/replays through fresh connections retain
one delivery/version without another handler call. It does not simulate a lost
commit acknowledgement. A separate test-only completion-port wrapper suppresses
its result after the real PostgreSQL transaction commits, returning Unavailable
to the worker. Fresh-connection retries recover the stored delivery/version
without another handler invocation or reservation release. These paired fixtures
model both sides of storage uncertainty at the port boundary; they do not inject
an actual PostgreSQL protocol acknowledgement loss or database failover.

## Capacity and validation

Hosted verification runs on manual dispatch only. Development, pull-request
and merge validation normally run locally.
CI uses compact development/test artifacts without debug information or
incremental compilation, while preserving assertions and the verification
matrix. This affects build storage only; application and local development
profiles remain unchanged. See the [verification guide](../.github/agent-guides/verification.md).

Capacity planning must use measured workload inputs rather than total
registered users or daily averages. Measure provider-bound fraction and
1/5/15-minute peaks, active queues per partition, job size, stored history volume, and
provider latency before setting pool sizes and service levels. A dedicated
PostgreSQL instance isolates queue writes, index churn, vacuum, and locks from
application/read-model workloads.

Acceptance tests must cover weighted shares for continuously eligible users,
mixed costs, cost larger than base quantum, bounded deficit, noisy and quiet
users, sleeping/retry queues, cross-provider user-rate contention, FIFO,
duplicate admission/completion, lease takeover, cache loss, publisher outage,
application expiry races and rolling replica failure. Quarantine/release tests
apply only if that optional enhancement is implemented.
Benchmark sparse and dense active sets at representative and stress-test
cardinalities. Record claim p95/p99, lock waits, I/O, autovacuum,
connection pressure, queue age, and recovery time. Do not infer that user
count alone predicts scheduler load.

With synthetic sustained eligible demand, also measure provider-start slot
utilization and start gaps. Test that blocking one user does not create an idle
provider slot while another user can be claimed, subject to the bounded claim
processing and shared provider ceilings described above. Set numeric
acceptance thresholds before production cutover.

## Optional partitioned mode

Strict mode serializes one short decision stream per fairness partition; it
does not serialize provider calls. If a measured provider partition reaches a
claim-coordination bottleneck, a later opt-in mode may assign queues to stable
shards and allocate provider permits. WDRR remains exact within a shard;
cross-shard service and burst bounds must be documented and measured. This is
Milestone 8, not part of the initial strict contract.

Decision [0095](decisions/retries.md#decision-0095) specifies explicit
known-abort retries for application cancellation and individual expiry
transactions. Implementation and acceptance are tracked in that decision; expiry
batches must retain earlier commits without replaying a whole pass.

Cancellation now implements decision 0095 through an explicit retry constructor;
the legacy constructor remains single-attempt. Scoped and unscoped commands share
the same known-abort transaction boundary and preserve started request semantics.

Expiry now implements decision 0095 per candidate, including global/partition
passes and scoped single-job commands. Discovery remains single-attempt; a later
candidate failure retains earlier commits and never restarts the whole pass.

Decision [0096](decisions/retries.md#decision-0096) specifies explicit
per-candidate transaction retries for lifecycle recovery, retaining bounded pass
partial commits, original token/reason inputs and fresh locked time/state checks.
Its acceptance checklist tracks implementation; no runtime retry policy is implicit.

Handoff recovery now implements explicit per-candidate known-abort retries under
0096 through the shared decline transaction and its expired-only revalidation.
Existing construction stays single-attempt; bounded discovery remains outside retry.

Started-lease retry recovery now implements 0096 per candidate. The original
retry policy/delay survive SQL retries; fresh locked database time determines
readiness and deadline eligibility without changing FIFO/pending/credit/rates.

All four terminal lifecycle recovery adapters now share decision 0096 per-candidate
known-abort retries through explicit constructors. Original reason/token/events
and fresh locked revalidation preserve once-only FIFO, counters, outbox and audit,
including unstarted reservation release for leased expiry/cancellation.

Decision [0097](decisions/retries.md#decision-0097) specifies explicit
known-abort retry for independent outbox claim/ack writes and whole atomic bounded
retention passes. The publisher stays outside retry. Its checklist tracks
implementation and preserves delivery fencing and existing maintenance locks.

Outbox now implements 0097 explicit known-abort retry independently for claim
and acknowledgement. Publisher execution remains outside both retry loops; the
original delivery/generation fences ack, including expiry/takeover after backoff.

Retention now implements 0097 explicit known-abort retry for the entire atomic
bounded pass. Fresh database age/discovery and locked eligibility checks retain
original command/audit inputs; only the committed pass contributes counts/cursor.

Decision [0098](decisions/retries.md#decision-0098) specifies explicit
known-abort retries for queue hold/weight and partition pause/drain desired-state
commands. Each retry reloads locked state and preserves scheduling metadata; its
acceptance checklist tracks implementation without changing HTTP permissions.

Queue hold and weight now implement 0098 explicit known-abort retry with original
desired values and audit identity. Fresh partition/queue locks revalidate current
state and weight maximum. Leases, FIFO, earned credit and rate state are retained.
A missing queue, repeated hold or repeated release completes rollback before
returning so the next dispatch can immediately acquire the partition lock.

Partition pause and drain now share 0098 explicit known-abort retry through the
mode repository. Fresh locked exclusions and actual before/after audit preserve
accepted work, leases, counters and rate state after competing mode changes.

Decision [0099](decisions/retries.md#decision-0099) specifies explicit
known-abort retries for versioned provider policy setters, reloading rate anchors,
limits, reservations and versions under the partition lock. Its acceptance
checklist tracks implementation while preserving existing read-only inspection.

Provider rate now implements 0099 explicit known-abort retry with fresh database
time and current slot/last-start anchors. Original desired interval and audit
identity survive retries; inspection remains a separate single read.

Provider concurrency and unstarted capacity now implement 0099 explicit known-
abort retry under the partition lock. Current limits, usage and independent policy
versions are reloaded; leases/counters remain intact through decreases/refusals.

Decision [0100](decisions/retries.md#decision-0100) specifies
explicit known-abort retries for observed-version retry wake and create-only
partition/global provisioning. Original scope/version/configuration/audit inputs
survive fresh checks; its acceptance checklist tracks implementation.

Retry wake now implements 0100 explicit known-abort retry for scoped and unscoped
commands. Original observed version/scope and audit identity survive discovery and
fresh locked checks; only readiness and its committed audit can change.

Partition/global provisioning now implements 0100 explicit known-abort retry,
retaining create-only matching/conflict behavior, original validated configuration
and actor, atomic creation/audit and all existing runtime state on repeats.

Decision [0101](decisions/retries.md#decision-0101) specifies explicit
known-abort retries for audited repairs, retaining original scope/budget and
fresh locked recounts. Its checklist tracks implementation and the production
writer coverage audit; read-only reconciliation remains separate.

Head-only and atomic queue repair now implement 0101 explicit known-abort retry
with original scope/budget and fresh locked recounts. Actual before/after audit
and head-change/count-only credit rules retain all unrelated scheduling state.

Partition/global counter repair now implements 0101 explicit known-abort retry
with original budgets and fresh recounts under the normal writer locks. Refused
or no-op recounts add no audit; correction and actual before/after audit commit
once without changing other scopes or active job state.

The 0101 source audit now traces explicit retry configuration through all current
PostgreSQL application writer entry points, including delegated recovery, separate
publication writes and atomic maintenance. Legacy constructors remain single-attempt;
applications configure each adapter. Update the audit when adding a durable writer
or changing a retry boundary. Read-only observation and schema migration tooling
remain separate; this does not close the broader main implementation or load gates.


Decision [0102](decisions/operations.md#decision-0102) defines the remaining shared
user-rate control package: exact provider/tenant/namespace user targets, retained
start anchors, versioned audited setters and claim/start compatibility. It is
implemented. Public control ports and a replay-safe shared start-anchor migration
exist. Audited existing-row setters and inspection now use exact shared keys with
optional known-abort retry. Claim/start and diagnostics retain initial version-one
mismatch refusals but accept later audited versions; an old claim must decline
and redispatch after a version change. Successful start persists the shared anchor
with both slots and the marker. Independent HTTP controls and package acceptance
are implemented below. Upgrade readers before enabling setters.


The 0102 HTTP extension now has separate read-only and management constructors
with three exact-key paths under `/v1/user-rates/namespaces/`. An independent
`UserRateAuthorizer` receives the typed provider/tenant/namespace user key and
inspect/set operation; existing grants imply no access. Closed decimal-interval
requests and authenticated audit actors preserve the library's desired-state
semantics. Six registered GET/PUT operations and fifteen constructor profiles now
generate OpenAPI. Rust HTTP and PostgreSQL tests cover exact authority, closed
bodies, inspect/update/repeat flows at each shared scope, retained start anchors,
and authenticated audit values.


Decision [0103](decisions/runtime.md#decision-0103) specifies the remaining wake
hint package: one bounded PostgreSQL observation, explicit sample completeness
and opt-in monotonic runner waits capped by the original polling deadline.
Incomplete/error/stale hints never suppress periodic fenced dispatch. The public
port and bounded PostgreSQL observation now exist, reusing shared blocker rules
without locks or mutation. The runner now offers explicit opt-in database-relative waits with timeout/floor
and original polling deadline caps. Pools expose the same option, prevalidate all
lanes and keep hint reads outside their dispatch mutexes. Legacy entry points
retain configured polling.

The 0103 runtime integration fixture clarifies that future-only FIFOs return
`Continue`, not an empty active ring. Wake advice may shorten the existing pause
after the configured consecutive-continuation maximum. Earlier continuations
still resume promptly without hint reads; reaching a scan bound never means idle
or authorizes skipping the next fenced walk. The original pause deadline remains
the upper bound.


Decision [0104](decisions/runtime.md#decision-0104) defines the required cache
projection package. An optional inward-dependent cache member isolates L1 and
opt-in Redis dependencies, typed versioned policy/queue/health/wake observations,
explicit cache provenance, bounded expiry/refresh and PostgreSQL fallback. Cache
reads never become scheduler authority or implicit HTTP reads. Implementation is
complete within the documented cache boundary. The optional member now supplies typed projection/source contracts
and bounded provisional candidate views. Serialization/hashing dependencies stay
inside the optional member. Bounded exact-key codecs cover all seven families.
The envelope, tagged value and typed records require JSON objects with unique
fields. Family and enum labels must be strings. Arrays are reserved for
collections such as queues and blockers. Health blockers must agree
with the gates observed in that snapshot.
L1 and opt-in Redis storage/expiry/fallback/refresh are now implemented below;
existing constructors install no cache.


Decision [0105](decisions/runtime.md#decision-0105) resolves the planned clock
interface as a core monotonic elapsed-time port consumed by non-authoritative
cache expiry. The optional cache supplies a standard local implementation;
PostgreSQL scheduling/lease/rate/recovery time remains server-owned. Cache integration
and regression evidence are implemented; local time never enters durable writers.


The 0104/0105 L1 implementation now provides explicit serialized-entry/capacity,
TTL and source-timeout budgets with indexed LRU and expiration. Hits update
only the requested entry. Reads report remaining residency and source/memory
provenance. Minimum policy versions turn old cache entries into misses and refuse
old source values. Missing rows are not cached; valid oversized source values
succeed uncached. Exact-key bounded sequential refresh preserves prior cache-only
progress on a later source failure. Clock rollback/clear invalidate old-generation
fills. The core elapsed-clock port is consumed only for advisory cache residency;
PostgreSQL still owns all durable scheduling time. Advisory cached wake
composition and real PostgreSQL cache-recovery evidence are implemented below. Existing
management/runtime constructors acquire no implicit cache behavior.


The implemented 0104 opt-in Redis layer uses fixed exact-key bounded
PTTL/STRLEN/GET script reads and atomic positive SET PX writes. Explicit operation
budgets include lazy connection acquisition. Each command uses its current
read or write timeout even when reusing the connection. L1 promotion must preserve the
smaller remaining Redis/L1 residency. The initial Redis read sets an
absolute upper bound that still applies if the local cache clock stalls.
Cache failures remain source misses and
cannot fabricate empty or successful source observations. No implicit HTTP cache
or Redis execution authority is added. Eight real Redis fixtures verify storage,
expiry, corruption, version floors, outage fallback and bounded rebuild from an
explicit synthetic source. PostgreSQL-backed recovery evidence follows below.


The remaining 0104 integration contract now specifies an explicit cached wake
wrapper: full-provenance observations remain available, while its advisory wake
port preserves original PostgreSQL timestamps and typed source errors. Applications
opt into 0103 hint-enabled runners; no authoritative port or existing constructor
is replaced. Runtime polling caps and normal PostgreSQL claim/start checks remain
required under stale/missing/unavailable caches. The wrapper and real composition
checks are now implemented.


0104's real PostgreSQL/Redis integration now verifies all seven read families,
cache loss/rebuild and known policy floors without durable mutation. Stale ready
advice cannot bypass real queue holds, FIFO, coordinator fencing or attempt-start
checks. Continuous runner and pool composition preserves polling/shutdown under
far-future cached advice and Redis loss while future work remains unleased.
PostgreSQL/runtime/SQLx integration edges are dev-only; default cache dependencies
exclude Redis and core retains no normal dependencies. This completes the cache
implementation boundary, not broader main or deferred deployment/load acceptance.


Decision [0106](decisions/runtime.md#decision-0106) now defines the remaining
M5.05 telemetry package: an opt-in application-installed OpenTelemetry metrics
layer over six fixed bounded operation spans, explicit histogram buckets, and
application-owned exporter/dashboard examples. Core and durable timing remain
independent of telemetry. Span elapsed distributions describe local lifetimes,
including dropped/error futures, not durable successes, provider transport times
or liveness. Implementation and artifact validation follow.


The 0106 runtime metrics layer is now implemented with explicit bounded bucket
validation, six fixed operation labels and scoped application-owned Meter/
subscriber composition. Handler, outbox dispatch and retention pass now emit
fixed skip-all spans around their original bounded futures. SDK tests cover all
six actual operations, privacy, errors/drop/timeout counts and subscriber isolation.
Feature-disabled scheduling and durable authority are preserved. Exporter,
collector and dashboard references are now implemented below; no HTTP metrics route
or production acceptance changes.


0106 now supplies a runnable application-owned stdout/OTLP example and pinned
Collector/Prometheus/Grafana reference with two dashboards. Real wire validation
confirms three closed dispatch observations/traces, cumulative count/buckets,
resource-label translation, provisioned dashboards and all nineteen queries through
Prometheus, plus Grafana datasource access. Management panels require a separate
application-authenticated scrape and remain empty in the synthetic demo. The
validator isolates ambient OTEL settings, checks sanitized exporter failure and
cleans up a unique local project. All exporter/TLS/SDK/bridge dependencies remain
dev-only; libraries install no globals. These are finite functional artifacts,
not production workload, overhead, alert/SLO or deployment acceptance.


Decision [0107](decisions/runtime.md#decision-0107) now defines M5.06 reporting via a
separate audit delivery ledger and application-owned sink. Planned atomic capture
and a frozen bounded historical backfill avoid sequence/commit-order gaps. New
audit metadata writes and a migration writer barrier are intentional upgrade costs;
no payload, audit pruning or execution authority is added. Explicit identity
binding, fenced at-least-once export and idempotent conflict-refusing sink behavior
are required. Implementation and real PostgreSQL/runtime evidence follow.


The initial 0107 implementation now supplies core reporting contracts and a
forward capture schema. New audit inserts create delivery intent in the same
transaction; the trigger is invoker-only and binds its companion table to the
audit table's schema. Upgrade/replay freezes existing history after a writer
barrier without bulk fill and preserves source data/progress/receipts. Applications
must coordinate writer grants and migration budgets before resuming old writers.
Create-only source/destination binding now audits the caller and refuses retargeting.
Bounded backfill serializes its frozen checkpoint, reads one bounded prefix plus
lookahead, and inserts missing intents atomically without resetting receipts.
All source adapters support explicit known-abort retry with original identity,
limits or receipt. Claim orders by next eligibility and then audit ID.
New intents enter at capture or backfill time and retries rejoin at lease
expiry so one unavailable delivery cannot monopolize a sequential reporter.
The upgrade preflight and a forward migration verify that `enqueued_at` is
a non-null, full-precision `timestamptz` with a `statement_timestamp()`
default. Incompatible columns require [reviewed repair](../crates/wdrr-scheduler-postgres/migrations/README.md#audit-delivery-eligibility)
before reporting resumes.
Claim locks one unpublished intent with SKIP LOCKED, suppresses
oversized serialized data before transfer, and installs a database-time generation
lease. Version-one JSON explicitly lists current audit columns; wide integers are
decimal strings and finite UTC years 0001–9999 preserve microseconds. Unknown future
columns are excluded. Acknowledgement locks only a matching live claim and
rechecks expiry after waiting. Replays of a committed receipt return its
same-generation result without locking or writing the delivery. The runtime
`AuditReporter` bounds one backfill/claim/sink/ack step with an explicit timeout
and busy/idle/retry delays. Shutdown drains the current operation and stops
new steps. Unavailable or
uncertain work waits for retry; permanent source/sink refusals return for caller
intervention. The application reference sink now demonstrates separate PostgreSQL
store acceptance with immutable insert-or-compare semantics and only INSERT/SELECT
runtime privileges. Real dual-store fixtures cover replay, ack failure, uncertain
post-commit responses, shutdown/timeout/task abort and conflicts. Source writer locks
are released before sink calls and source scheduling/audit data remain unchanged.
The standalone application example now owns explicit migrate/init/configure/once/
run commands, role/configuration guidance and bounded pool/operation teardown.
SIGINT/Unix SIGTERM request bounded drain; missing/invalid configuration refuses.
It installs no library globals or HTTP permissions. A disposable two-store command
validator now checks real setup, binding, step/continuous delivery, SIGTERM drain,
sanitized errors and conflict refusal through a separate CI job. No hosted CI,
production durability, deferred-load acceptance or zero-cost upgrade is claimed.
