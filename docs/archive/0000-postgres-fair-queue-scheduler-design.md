# 0000 — Archived PostgreSQL fair queue design

> Historical design kept for context. It does not define the current product
> contract and must not be used for implementation. See the active
> [WDRR scheduler design](../0002-wdrr-scheduler-design.md).

## Historical status

This was an earlier, application-specific proposal. Its implementation-status
claims and configuration examples were removed for public archiving. The
active design supersedes its algorithm, schema, and rollout guidance.

This document defines a queue whose fairness properties come from its durable
data model and claim transaction, not from look-ahead in an external FIFO
delivery system.

## Decision summary

Build the new scheduler as a **PostgreSQL-backed, eligibility-aware
round-robin work queue** with one logical FIFO per effective user and provider.

The central decisions are:

- PostgreSQL is the source of truth for pending jobs, ordering, rate state,
  leases, retry state, quotas, and terminal disposition.
- A scheduler partition atomically leases work through weighted deficit round
  robin (WDRR) over eligible user queues.
- Each visit adds the queue's configured quantum to its persisted deficit; a
  FIFO head is leased only when its declared cost fits that deficit.
- User and provider rate slots are advanced in the same transaction that
  creates the job lease.
- PostgreSQL row locks serialize scheduling state across application replicas.
- Integration events are recorded in a transactional outbox and delivered by an
  application-supplied publisher; no message transport is authoritative.
- Redis is not required for queue correctness or rate-limit correctness.
- Queue weights, quanta, and job costs are explicit, bounded configuration.
- All application and scheduler replicas share durable state. No process-local
  cursor, deficit, rate state, or leader election result is authoritative.

This design favored correctness and operability over maximum FIFO-stream
throughput. Capacity must be established from representative load tests.

## Why a database queue

A globally ordered FIFO delivery system cannot directly select the head of each
user's queue. Tuning a delivery window only bounds how much later work can be
observed; it cannot provide strict per-user fairness. A strict solution needs a
store that directly selects each user's FIFO head.

The implementation therefore avoids:

- Global FIFO delivery as the fairness mechanism.
- Delayed redelivery as normal rate-limit scheduling.
- One durable delivery consumer per user.
- An unbounded in-memory look-ahead buffer.
- A Redis index that must stay synchronized with a separate durable queue.
- Treating a higher user rate limit as an implicit scheduling weight.

PostgreSQL provides durable rows, transactional updates, row-level locking, and
`SKIP LOCKED`, which PostgreSQL explicitly identifies as suitable for avoiding
contention among consumers of a queue-like table. See the official
[locking-clause documentation](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
and [row-level locking documentation](https://www.postgresql.org/docs/current/explicit-locking.html#LOCKING-ROWS).

## Goals

The new queue must:

1. Prevent one user from starving another eligible user.
2. Enforce global per-user and per-provider rates without bursts above the
   configured smooth rate.
3. Enforce provider concurrency independently from provider rate.
4. Preserve FIFO order for one effective user and provider.
5. Bound pending work per effective user and globally.
6. Survive process restarts without losing the fair rotation.
7. Run correctly with multiple application replicas.
8. Support cancellation, expiration, retry, and terminal failure explicitly.
9. Keep already-admitted work valid if a user is later disabled.
10. Make duplicate admission and completion idempotent.
11. Expose enough state to diagnose starvation and queue drift directly.

## Non-goals

The first version will not provide:

- A single global FIFO across users.
- User priority tiers or paid weights.
- Variable scheduling cost per job.
- More than one concurrent in-flight job for the same user/provider queue.
- Exactly-once external provider calls. External calls are at least once unless
  the provider accepts an idempotency key.
- Indefinite retention of completed queue history.
- A generic distributed message broker. This was a specialized work queue.

## Terminology

- **Original user**: the user that requested the job.
- **Effective user**: the identity that owns rate, quota, and fairness share.
  This may be a directly configured user or a resolved parent identity.
- **User queue**: one FIFO identified by `(provider, effective_user_id)`.
- **Eligible user**: a user whose head job is ready and unexpired and whose
  global user rate slot is available.
- **Fairness partition**: the strict scheduling scope, normally
  `(namespace, tenant, provider)`. It owns one WDRR ring and provider policy.
- **Scheduling visit**: one WDRR visit of an eligible user queue. A visit adds
  quantum to the queue's deficit and may lease its FIFO head.
- **Scheduling turn**: one successful job lease from one partition rotation.
- **Weight / quantum**: relative service share under contention, not a rate
  limit. A weight is converted to a bounded integral quantum.
- **Cost**: bounded positive work charged to a job's queue deficit. Equal-cost
  jobs use cost one.
- **Lease**: time-bounded ownership of one job by one worker.
- **Attempt**: an external provider call. A lease lost before a call may consume
  rate capacity without increasing the provider-attempt count.

## High-level architecture

```mermaid
flowchart LR
    E[Domain event projector] --> A[Admission transaction]
    A --> J[(PostgreSQL fair-queue jobs)]
    J --> S[Fair claim transaction]
    S --> W[Provider worker]
    W --> P[External provider]
    W --> O[Transactional outbox]
    O --> N[Application-supplied publisher and handlers]

    C[Admin configuration] --> J
    R[Lease and expiration reaper] --> J
```

The queue is a PostgreSQL state machine. An application-supplied publisher may
deliver resulting commands, but publisher failure cannot lose a job: unpublished
outbox records are retried and workers poll PostgreSQL according to the next
known eligibility time.

## Why PostgreSQL is the best fit

PostgreSQL matched the queue's dominant requirements:

- Fair selection needs indexed queries over per-user heads, not sequential FIFO
  delivery.
- Admission, deduplication, pending quotas, and queue insertion can be one
  transaction.
- Job claim, rate reservation, fair-turn advancement, and lease creation can be
  one transaction.
- Row locks provide cross-replica coordination without a separate distributed
  lock service.
- Queue state is inspectable and repairable with ordinary operational tooling.
- The expected dispatch rate is low enough that correctness-oriented SQL is a
  better tradeoff than a high-throughput FIFO delivery stream.

Use `READ COMMITTED` transactions with explicit row locks. The claim path does
not require `SERIALIZABLE` isolation when every mutable invariant is protected
by the capacity, provider, user-rate, user-queue, and job rows locked in a
consistent order.

## Durable data model

The names below match the scheduler's SQLx migration.

### `fair_queue_jobs`

One row per logical provider job.

| Column | Purpose |
| --- | --- |
| `job_id UUID PRIMARY KEY` | Stable logical ID supplied by the application. |
| `provider TEXT` | Provider queue and rate-limit scope. |
| `effective_user_id UUID` | Fairness, quota, and user-rate owner. |
| `original_user_id UUID` | Audit identity of the requester. |
| `user_sequence BIGINT` | Monotonic FIFO position within one user/provider queue. |
| `payload JSONB` | Versioned provider-job payload. |
| `payload_version SMALLINT` | Explicit deserialization version. |
| `status TEXT` | Queue state described below. |
| `available_at TIMESTAMPTZ` | Earliest retry or initial scheduling time. |
| `expires_at TIMESTAMPTZ` | Business deadline, not only infrastructure retention. |
| `attempt_count INTEGER` | External provider calls already started. |
| `last_attempt_started_at TIMESTAMPTZ NULL` | Distinguishes an unused lease from an uncertain external-call outcome. |
| `cancel_requested_at TIMESTAMPTZ NULL` | Cooperative cancellation marker for a leased job. |
| `lease_owner UUID NULL` | Worker instance holding the current lease. |
| `lease_token UUID NULL` | Fencing token unique to this lease. |
| `lease_expires_at TIMESTAMPTZ NULL` | When another worker may recover the job. |
| `correlation_id UUID` | Stable tracing correlation. |
| `trace_context JSONB` | Propagated trace fields without sensitive payload data. |
| `last_error_code TEXT NULL` | Bounded machine-readable failure category. |
| `created_at`, `updated_at` | Operational timestamps. |

Required constraints and indexes:

- Unique `(provider, effective_user_id, user_sequence)`.
- Unique logical `job_id` for idempotent admission.
- Partial index for schedulable states on
  `(provider, effective_user_id, user_sequence)`.
- Partial index for lease recovery on `(lease_expires_at)`.
- Partial index for expiration on `(expires_at)`.
- Check constraints for valid timestamps, attempts, and state-specific lease
  fields.

### `fair_queue_user_provider_state`

One row per active or recently active user/provider queue.

| Column | Purpose |
| --- | --- |
| `provider`, `effective_user_id` | Composite primary key. |
| `next_user_sequence BIGINT` | Sequence allocated to the next admitted job. |
| `head_job_id UUID NULL` | Direct pointer to the FIFO head. |
| `head_available_at TIMESTAMPTZ NULL` | Denormalized eligibility for indexed selection. |
| `head_expires_at TIMESTAMPTZ NULL` | Denormalized deadline for indexed selection. |
| `head_status TEXT NULL` | Prevents selection while the head is leased. |
| `pending_count INTEGER` | Transactional per-user/provider quota counter. |
| `oldest_pending_at TIMESTAMPTZ NULL` | Starvation and SLA signal. |
| `weight INTEGER` | Bounded relative service share. |
| `quantum BIGINT` | Bounded WDRR credit added per visit. |
| `deficit BIGINT` | Persisted WDRR credit, capped and never negative. |

The head fields are updated in the same transaction as admission, lease,
completion, retry, cancellation, or expiration. A reconciliation task verifies
them against the jobs table.

Add indexes for ring traversal and schedulable heads beginning with the
fairness-partition key. Confirm the final column order with `EXPLAIN (ANALYZE,
BUFFERS)` against representative active-user counts.

### `fair_queue_user_rate_state`

One row per effective user across all providers.

| Column | Purpose |
| --- | --- |
| `effective_user_id UUID PRIMARY KEY` | Global user-rate owner. |
| `next_allowed_at TIMESTAMPTZ` | Next smooth-rate slot across all providers. |
| `updated_at TIMESTAMPTZ` | Cleanup and diagnostics. |

### `fair_queue_user_config`

This table stores explicit per-user `requests_per_minute` and admission
enablement overrides. The scheduler uses the configured limit when present and
otherwise the default. Runtime rate timestamps remain in
`fair_queue_user_rate_state`, so deleting an override does not erase scheduling
state. The effective user is resolved before admission so the scheduling hot
path never calls an external identity service.

### `fair_queue_provider_state`

One row per provider.

| Column | Purpose |
| --- | --- |
| `provider TEXT PRIMARY KEY` | Provider identity. |
| `mode TEXT` | `enabled`, `draining`, or `paused`. |
| `requests_per_second INTEGER` | Smooth provider dispatch rate. |
| `next_allowed_at TIMESTAMPTZ` | Next smooth provider-rate slot. |
| `current_turn BIGINT` | Monotonic fair-rotation counter. |
| `in_flight INTEGER` | Active provider calls. |
| `max_concurrent INTEGER` | Independent provider concurrency limit. |
| `pending_count BIGINT` | Transactional provider-capacity counter. |
| `pending_limit BIGINT` | Provider pending-work ceiling. |
| `updated_at TIMESTAMPTZ` | Operational timestamp. |

Provider policy and runtime scheduling state intentionally share this locked
row so rate reservation, concurrency, mode, and fair-turn advancement remain
atomic.

### `fair_queue_capacity_state`

One singleton row stores the exact global pending count and configured hard
limit. Admission and terminal transitions update it transactionally. This row
serializes only capacity mutations, not claims or provider calls; at the
expected traffic rate that simplicity is preferable to an approximate global
limit.

### Transactional terminal outbox

If the queue database and event store cannot commit the domain outcome in one
transaction, insert a domain command into a transactional outbox in the same
transaction that changes the job state. The outbox publisher uses a
deterministic delivery ID. This prevents a committed queue outcome from being
lost when the delivery transport is temporarily unavailable.

## Job state machine

```mermaid
stateDiagram-v2
    [*] --> Pending: admitted
    Pending --> Leased: fair claim
    RetryWait --> Leased: fair claim after available_at
    Leased --> Succeeded: handler completed
    Leased --> RetryWait: transient failure
    Leased --> Failed: terminal failure
    Leased --> Cancelled: cancellation before attempt start
    Leased --> Pending: lease expired before known attempt
    Leased --> RetryWait: lease expired after attempt start
    Pending --> Expired: deadline elapsed
    RetryWait --> Expired: deadline elapsed
    Pending --> Cancelled: domain cancellation
    RetryWait --> Cancelled: domain cancellation
    Succeeded --> [*]
    Failed --> [*]
    Expired --> [*]
    Cancelled --> [*]
```

Use database constraints and transition functions or repository methods so an
arbitrary update cannot create an impossible state.

`Leased` is intentionally the only in-flight state. Whether an external call
started is recorded by `attempt_count` and an attempt audit event. A lease
reaper must be conservative because a process can die after the provider
accepted a request but before the database recorded completion.

## Admission transaction

Admission is performed by the event projector after domain acceptance.

1. Resolve the effective user ID outside the transaction. Retry resolution
   failures; do not silently fall back to the child identity.
2. Begin a PostgreSQL transaction.
3. Lock the singleton capacity row, provider state, global user-rate state, and
   then lock or create the `(provider, effective_user_id)` state row.
4. Return the existing job when `job_id` is already present. Deduplication does
   not consume quota or allocate another sequence.
5. Verify queue mode, provider admission policy, user admission enablement,
   deadline, payload size, per-user/provider quota, provider quota, and global
   quota.
6. Allocate `user_sequence` from the locked state row.
7. Insert the job as `pending`.
8. Increment the user, provider, and global pending counters and set head
   metadata if the user queue was empty.
9. Commit.
10. Optionally issue `NOTIFY` after commit to wake idle provider workers.

User disablement affects new admission only. Previously admitted jobs continue
unless explicitly cancelled by a domain command.

Provider and global modes are explicit:

- `enabled`: accept and process new jobs.
- `draining`: reject new jobs but finish admitted jobs.
- `paused`: reject new jobs and stop new leases; reapers and expiration still
  run.

This avoids overloading one ambiguous Boolean with admission and processing
semantics.

## WDRR scheduling policy

For each fairness partition, start after its persisted ring cursor and visit
active queues in stable order. Add the queue quantum to its persisted deficit,
capped at the configured maximum. Lease only a ready FIFO head whose cost fits
the deficit and whose global user rate slot is available. On a successful lease,
deduct cost and persist that user as the new ring cursor.

With equal cost jobs and weights A=1, B=2, C=1, the expected long-run share is
one service unit for A, two for B, and one for C:

```text
A1 -> B1 -> C1 -> B2 -> A2 -> B3 -> C2 ...
```

Rate-limited, retry-waiting, empty, or paused queues are skipped without
blocking other eligible queues. They retain only their bounded deficit and do
not receive an unbounded catch-up burst when they become eligible. New queues
join at the ring tail with zero, or another explicitly configured bounded,
deficit. Stable effective-user resolution, quotas, and bounded weights prevent
identity splitting or configuration from manufacturing extra shares.

## Atomic claim transaction

All coordinator replicas use the same claim operation. Multiple application
replicas are safe because mutable rows are locked in the same order and only
one fenced coordinator can claim a strict fairness partition at a time.

1. Begin a short `READ COMMITTED` transaction.
2. Acquire or renew the database-backed partition coordinator lease. Increment
   its monotonic scheduler fence on takeover; a replica that cannot own the
   current fence returns without scheduling.
3. Lock the provider/partition state row with `FOR UPDATE SKIP LOCKED`. If
   another coordinator is scheduling it, return without waiting.
4. Stop if the provider is paused, its rate slot is in the future, or its
   concurrency limit is full.
5. Visit a bounded number of user queues after the persisted cursor. For each,
   lock state, add capped quantum, and test head readiness, expiry, user rate,
   and cost.
6. Lock both the selected user/provider state and global user-rate row with
   `FOR UPDATE SKIP LOCKED`. If a cross-provider claim changed eligibility
   before the locks were obtained, repeat selection using the transaction's
   next `READ COMMITTED` statement snapshot.
7. Lock the referenced head job and revalidate its state and deadline.
8. Create a unique lease token and mark the job `leased` with a bounded lease
   deadline.
9. Advance provider and user `next_allowed_at` from database time using ceiling
   division so the smooth configured rate is never exceeded.
10. Deduct job cost from the selected queue deficit, advance the ring cursor and
    partition turn, and increment provider `in_flight`.
11. Commit and return the leased job to a worker.

The job remains the user's head while leased. This guarantees one in-flight job
per user/provider FIFO and prevents a later job from overtaking it.

Immediately before the external call, the worker performs a second short
transaction fenced by `(job_id, lease_token)`. It rechecks cancellation and
deadline, increments `attempt_count`, and sets `last_attempt_started_at`. Only
after that transaction commits may the worker call the provider. A lease that
expires without this marker can safely return to pending without consuming an
attempt; a lease that expires after the marker has an uncertain external
outcome and follows the normal retry or terminal policy.

Use PostgreSQL server time consistently. Application-host clocks must not
determine ordering, lease expiry, or rate slots.

When no job is claimable, return the earliest relevant provider, head, user, or
lease-recovery timestamp as a wake-up hint. Workers cap that sleep and retain a
polling fallback so correctness never depends on `NOTIFY`.

## Rate limiting

The initial implementation uses a smooth, burst-size-one leaky bucket expressed
as `next_allowed_at` timestamps.

```text
provider_interval = ceil(1 second / provider_requests_per_second)
user_interval     = ceil(60 seconds / user_requests_per_minute)
```

A successful claim advances both current slots:

```text
provider.next_allowed_at = max(now, provider.next_allowed_at) + provider_interval
user.next_allowed_at     = max(now, user.next_allowed_at) + user_interval
```

Because one provider row and one global user row are locked in the same claim
transaction, no separate Redis Lua reservation is required. The user row makes
the user rate global across the configured providers.

Rate limits are ceilings, not fairness weights. A user configured for a higher
maximum still receives one turn per round under contention; the higher limit
only makes that user eligible more often.

Configuration changes apply to future claims. They do not move
`next_allowed_at` backward and create an immediate burst. Deleting a custom
limit reverts to the default without deleting runtime rate state.

## Provider concurrency

Rate and concurrency solve different problems:

- Rate limits how frequently calls may start.
- Concurrency limits how many calls may remain unfinished.

The provider state stores `in_flight` and `max_concurrent`. Every lease that is
about to call the provider increments `in_flight`; every success, failure,
retry, cancellation, or expired-lease recovery decrements it exactly once using
the lease token as an idempotency key.

The external request timeout must be shorter than the lease duration. Workers
renew a lease only while they are actively handling the same fenced job. A
maximum lease lifetime prevents indefinite renewal caused by a stuck handler.

## Completion and retry

Completion is a short transaction fenced by `(job_id, lease_token)`:

1. Lock the leased job and verify the token.
2. Record success or terminal failure.
3. Decrement provider `in_flight` once.
4. Decrement the user, provider, and global pending counters for a terminal
   state.
5. Advance `head_job_id` and its denormalized metadata to the next non-terminal
   sequence, or clear the head when the queue is empty.
6. Insert any required domain command into the transactional outbox.
7. Commit.

For a transient provider failure:

- Decrement `in_flight`.
- Keep the same job at the user's head.
- Set `status = retry_wait` and compute `available_at` with bounded exponential
  backoff and jitter.
- Do not decrement pending count.
- Stop retrying at the attempt limit or business deadline.

A retrying user never blocks another user's queue. It intentionally blocks
later jobs for the same user/provider to preserve FIFO.

## Expiration and cancellation

Business expiration is a first-class terminal outcome.

- Admission rejects jobs whose deadline already elapsed.
- The claim query excludes expired heads.
- A batch reaper locks expired pending or retry-waiting jobs with
  `FOR UPDATE SKIP LOCKED`, marks them expired, advances affected heads, adjusts
  counts, and emits the domain timeout outcome through the outbox.
- A worker rechecks the deadline immediately before an external call.
- Infrastructure cleanup never silently substitutes for a domain timeout.

Cancellation uses the same terminal transition and head advancement. A leased
job can be marked cancellation-requested; the worker checks that flag before
the provider call. Once a non-idempotent external call has begun, cancellation
cannot promise that the provider did no work.

## Pending quotas and capacity

Admission enforces a configurable quota per `(provider, effective_user_id)` by
checking and incrementing `pending_count` under the user/provider-state row
lock.

A useful upper bound is the work a user could process before expiration:

```text
pending_limit <= ceil(user_requests_per_minute * useful_queue_horizon_minutes)
```

The applicable limit depends on the configured rate, deadline horizon, and
business cap.

Also enforce:

- A global pending-job limit.
- An optional provider pending-job limit.
- A maximum serialized payload size.
- A maximum active-user count only if operational testing proves it necessary.

Reject admission explicitly when capacity is full. Do not accept work and hope
that TTL will silently remove it.

## Failure model

The queue provides at-least-once attempts with idempotent state transitions.

| Failure window | Required behavior |
| --- | --- |
| Projector fails before admission commit | Event redelivery retries admission. |
| Projector fails after admission commit | Stable `job_id` returns the existing job without quota growth. |
| Worker dies before the attempt-start marker | Lease reaper returns the job; one rate slot may be conservatively lost but no attempt is charged. |
| Worker dies after the attempt-start marker | The outcome is uncertain and the attempt is charged; lease recovery follows retry or terminal policy. |
| Worker dies during or after provider call | Lease eventually retries; provider idempotency key and domain deduplication prevent a second logical result where supported. |
| Worker completes after lease takeover | Old fencing token cannot change queue state. |
| Completion commits but delivery has not happened | Transactional outbox publishes later. |
| Delivery succeeds but publisher acknowledgment is lost | Deterministic delivery ID and consumer idempotency tolerate republish. |
| Database temporarily unavailable | Stop starting provider calls; resume from durable state. |
| Notification is lost | Timed polling discovers ready work. |

Every provider request should carry `job_id` as an idempotency key when the
provider supports one. Where it does not, duplicate-call risk must be documented
and bounded by short leases, request timeouts, aggregate-state checks, and
manual reconciliation.

## Reconciliation

Run small, bounded reconciliation tasks continuously:

- Recover expired leases and correct `in_flight` exactly once.
- Verify user/provider head pointers against the lowest non-terminal sequence.
- Recompute a suspicious pending counter from jobs for one queue at a time.
- Finalize expired work.
- Retry unpublished outbox rows.
- Detect jobs stuck in a state longer than its allowed duration.

Do not run an unbounded full-table repair in the scheduler hot path. Provide an
administrative command for a scoped provider or user repair and make it safe to
repeat.

## Multiple replicas

Every application replica may admit jobs and run provider worker loops. All
replicas use one shared scheduler database; pod-local state is never
authoritative. Coordination is based on durable leases, fencing, and row locks:

- A database-backed coordinator lease serializes WDRR cursor, deficit, provider
  rate, and turn advancement for one strict fairness partition.
- User-rate locking serializes one user's global rate across providers.
- User/provider-state and job locking preserve FIFO and single ownership.
- `SKIP LOCKED` makes losing coordinators move on instead of queueing behind a
  lock.
- Scheduler fences and job lease tokens reject late writes after failover.

Each container generates a unique instance ID at startup. On graceful shutdown,
it stops acquiring new work and finishes or relinquishes fenced leases. A
Kubernetes lease can reduce database contention, but PostgreSQL fencing remains
the correctness boundary.

Transactions must lock rows in the order `global capacity -> provider -> user
rate -> user queue -> job` wherever those rows are mutated. Claim transactions
do not change global capacity and begin at the provider row. Completion paths
may read a job without locking to discover its keys, then acquire locks in the
documented order and revalidate the job. Retry detected deadlocks with bounded
jitter.

## Integration delivery boundary

The scheduler core does not depend on a message broker or any other delivery
transport. It records integration commands and lifecycle events in the
transactional outbox. An application-supplied `OutboxPublisher` delivers them
with deterministic delivery IDs; downstream consumers must be idempotent.

Publisher delivery is asynchronous and not on the claim or completion hot path.
Workers use PostgreSQL polling and wake-up hints for scheduling, so correctness
does not depend on a notification channel. An unpublished outbox record is
observable and retried by the publisher.

## Public API shape

Keep the extension small and explicit:

```rust,ignore
pub trait FairQueueRepository {
    async fn admit(&self, job: NewJob) -> Result<AdmissionOutcome>;
    async fn claim_next(&self, provider: Provider, worker: WorkerId)
        -> Result<ClaimOutcome>;
    async fn mark_attempt_started(&self, lease: &Lease) -> Result<()>;
    async fn complete(&self, lease: &Lease, outcome: JobOutcome) -> Result<()>;
    async fn renew(&self, lease: &Lease) -> Result<LeaseDeadline>;
    async fn cancel(&self, job_id: JobId) -> Result<CancelOutcome>;
}
```

Do not expose raw deletion of admitted jobs. Cancellation, expiration, and
terminal failure are state transitions with domain outcomes.

Provider handlers receive a typed, versioned payload and return one of:

- `Succeeded`
- `Retryable { code, retry_after }`
- `TerminalFailure { code }`
- `AlreadyCompleted`
- `Expired`

Error text stored in the queue is bounded and sanitized. Full sensitive
provider payloads do not belong in traces or queue error columns.

## Configuration

Configuration values were removed from this public archive. Choose defaults
through the active design's performance and policy milestones.

Configuration validation must enforce:

- Positive rate and concurrency values.
- Lease duration greater than provider request timeout plus completion margin.
- Maximum lease duration greater than the normal lease duration.
- Positive bounded maintenance batch sizes.
- Pending limits consistent with the global cap.

## Observability

Metrics should be low-cardinality by default:

- Admissions, deduplications, and quota rejections by provider and result.
- Claims and completions by provider and outcome.
- Provider pending, retry-wait, leased, and terminal counts.
- Active and eligible user counts by provider.
- Oldest pending and oldest eligible age by provider.
- Claim transaction duration and lock-skip count.
- Rate-limited user skips and provider sleeps.
- Current in-flight versus maximum concurrency.
- Expired lease recovery count.
- Expiration and cancellation count.
- Retry attempts and terminal failures.
- Outbox backlog and oldest unpublished age.
- Reconciliation mismatch count.

Do not label general metrics by user ID. For user-level diagnosis, use bounded
structured logs, traces, and an authenticated administrative query.

Important spans:

- `postgres_fair_queue_scheduler::repository::admit`
- `postgres_fair_queue_scheduler::repository::claim`
- `postgres_fair_queue_scheduler::repository::mark_attempt_started`
- `postgres_fair_queue_scheduler::repository::complete`
- `postgres_fair_queue_scheduler::repository::recover_expired_leases`
- `postgres_fair_queue_scheduler::repository::cancel_user_jobs`
- `postgres_fair_queue_scheduler::repository::cancel_provider_jobs`

Record stable IDs, provider, state transition, attempt, wait duration, and
result. Do not record personal identifiers, provider response bodies, access tokens, or full job
payloads.

## Operational queries

The implementation should provide supported read-only operations for:

- Queue summary by provider and state.
- Oldest eligible jobs.
- One effective user's pending queues and positions.
- Current provider rate, next slot, concurrency, and mode.
- Current user rate and next global slot.
- Lease age and worker owner.
- Retry history for one job.
- Quota use and recent rejection reason.
- Reconciliation status.

Queue position is diagnostic, not a promised global ordinal. The useful SLA is
oldest eligible age and number of active eligible users ahead in the fair
rotation.

## Performance and storage

The hot claim path touches one provider row, one user-rate row, one user-queue
row, and one job row. Keep transactions short and never call a provider, an
outbox publisher, or an external identity service while holding database locks.

Use partial indexes restricted to non-terminal states. Delete or archive
terminal rows after a short diagnostic retention period. At sustained traffic,
partition jobs by creation month or terminal date only after measurement shows
that ordinary cleanup and autovacuum tuning are insufficient.

Load tests must measure:

- Claim throughput and p95/p99 transaction latency.
- Lock contention with multiple replicas.
- Autovacuum behavior under repeated lease/status updates.
- Expiration and lease-reaper impact.
- Index size at global capacity.
- Fairness while the database is near expected peak utilization.

## Security and privacy

- Store only the payload required for provider execution.
- Encrypt database connections and backups using existing platform controls.
- Keep personal identifiers and provider credentials out of scheduler metadata, metrics, and
  logs.
- Restrict administrative queue inspection and rate-limit mutation routes.
- Audit mode, limit, cancellation, and manual-repair changes.
- Bound payload and error sizes before persistence.
- Validate payload version and provider against an allow-list.

## Design invariants

1. A committed admission corresponds to exactly one logical `job_id`.
2. Deduplicated admission never increases pending count.
3. Only a valid lease token may complete, retry, or renew a leased job.
4. One user/provider queue has at most one leased head.
5. A later sequence never overtakes a non-terminal earlier sequence for the
   same user/provider.
6. Every successful claim advances exactly one provider turn.
7. An ineligible user cannot block an eligible user in another queue.
8. Provider and user rate timestamps never move backward.
9. Provider in-flight count changes exactly once per active lease lifecycle.
10. Terminal transitions decrement pending count exactly once.
11. Expiration produces a domain-visible outcome.
12. Queue correctness does not depend on an in-memory cursor, Redis key, or
    outbox delivery transport.

## Fairness acceptance criteria

The design is not complete until automated tests demonstrate:

- With A holding 10,000 pending jobs and B admitting one, B is selected no later
  than the next eligible-user round.
- With A rate-limited for 12 seconds, eligible B receives the next provider
  slot.
- Three continuously eligible users receive completed round claim counts that
  differ by at most one.
- A user that becomes eligible after sleeping receives one prompt turn but no
  catch-up burst.
- A retry-wait head blocks only its own user/provider FIFO.
- User rate is respected when the same user has jobs for multiple providers.
- Provider rate and concurrency remain within bounds across multiple process
  replicas.
- Worker death and lease takeover preserve FIFO and reject the old worker's
  late completion.
- Duplicate admission, completion, and outbox publication do not change
  logical outcomes.
- Queue restart retains round-robin position and does not rebuild fairness from
  arrival order.

## Test strategy

### Repository tests

- State-transition and constraint tests against PostgreSQL.
- Concurrent admission tests for deduplication, sequence allocation, and quota.
- Concurrent claim tests with several workers and providers.
- Clock-boundary tests using PostgreSQL time.
- Deadlock and transaction-retry tests.

### Property tests

- Generate arbitrary admissions, rate changes, claims, completions, retries,
  expirations, cancellations, and lease losses.
- Assert invariants after every operation.
- Compare scheduler output with a small in-memory reference round-robin model.

### Fault-injection tests

- Stop workers before and after attempt start.
- Fail completion and outbox commits.
- Delay one worker beyond lease expiry.
- Make the outbox publisher unavailable.
- Restart every application replica.
- Make the external identity service unavailable during admission resolution.

### Load tests

- One noisy user and many quiet users.
- Many users becoming eligible simultaneously.
- Cross-provider traffic from the same effective user.
- Provider latency longer than its rate interval.
- Queue at per-user, provider, and global capacity.

## Implementation plan

### Phase 1: contracts and schema

1. Define typed job ID, provider, state, lease token, and outcomes.
2. Add PostgreSQL migrations, constraints, and partial indexes.
3. Implement admission and read-only inspection repositories.
4. Add pending quotas and effective-user resolution at admission.

### Phase 2: fair claim and workers

1. Implement the atomic claim transaction and persisted round-robin turn.
2. Implement smooth user/provider rate timestamps.
3. Implement provider concurrency and fenced leases.
4. Run provider handlers directly from leased jobs.

### Phase 3: lifecycle completeness

1. Add completion, retry, bounded backoff, expiration, and cancellation.
2. Add lease recovery and head/counter reconciliation.
3. Add transactional outbox integration for domain outcomes.
4. Add administrative modes and repair operations.

### Phase 4: validation and cutover

1. Run fairness, property, fault-injection, and load tests.
2. Add dashboards and alerts before enabling provider calls.
3. Validate the application-supplied outbox publisher and idempotent consumer
   integration under delivery outage and recovery.
4. Use isolated table, worker, metric, and outbox-event namespaces so rollback
   is unambiguous.
5. Enable one provider in a controlled environment, then the remaining
   providers after acceptance criteria pass.

## Open decisions before implementation

These choices require product or provider confirmation, not scheduler
guesswork:

- Whether provider APIs accept `job_id` as an idempotency key.
- Whether strict FIFO must include retries or later same-user jobs may pass a
  retry-wait head.
- The final per-user/provider and global pending limits.
- Provider-specific request timeouts, concurrency, backoff, and lease duration.
- How long terminal queue history must remain queryable.
- Whether provider pause should allow already leased work to finish.
- Which database owns the queue and transactional outbox.

None of these decisions changes the core scheduler choice: durable per-user
FIFO heads are served by WDRR within the configured fairness partition.

## WDRR and replica-safety contract

The product target is strict weighted deficit round robin (WDRR), initially
using cost-one jobs but with explicit, bounded weights, quanta, job costs, and
maximum deficit.

### WDRR state and claim semantics

The scheduler persists a ring cursor on each fairness partition and a
`weight`, `quantum`, and `deficit` on each user/provider queue. A strict claim
transaction starts after the cursor, visits a bounded number of active queues,
adds each visited queue's quantum (capped at its configured maximum deficit),
and leases a ready FIFO head only when its cost fits the resulting deficit. A
successful lease deducts its cost and advances the cursor. A queue that is
empty, paused, retry-waiting, expired, or user-rate-limited is skipped without
blocking the rest of the ring.

Weight represents relative service share under contention. User and provider
rate limits remain absolute ceilings; a high-weight queue cannot bypass either
limit. Newly active queues join at the ring tail with zero, or another
explicitly configured bounded, deficit. Deficits never accumulate without a
configured cap.

### Container replicas and global coordination

All application, scheduler, and worker replicas share a scheduler database.
The fairness-partition key is normally `(namespace, tenant, provider)` and
never includes a pod or replica ID. Each scheduler container creates a unique
instance ID, but this identity is used only to own leases and audit activity.

Replicas acquire a short-lived database-backed coordinator lease for a
partition. The lease takeover increments a monotonic scheduler fence. Only the
current fence holder may advance the WDRR cursor, reserve provider capacity, or
create new job leases. Job completion and retry operations remain protected by
the job's own lease token. This protects against a paused or partitioned former
coordinator writing after another replica has taken over.

Workers are not serialized: any healthy worker replica may execute a job after
it receives a valid fenced lease. This makes provider-call throughput scale
horizontally while preserving one exact WDRR decision stream for each strict
partition. Kubernetes leader election can reduce lease contention but is not a
correctness boundary; PostgreSQL fencing is.

### Scaling contract

Strict WDRR and a smooth provider-wide rate require one logical serialized
claim decision per fairness partition. This is a small control-plane operation,
not a restriction on parallel provider calls. Different providers and tenants
use independent partitions and therefore scale independently.

If measurement shows that one strict partition is a bottleneck, an opt-in
`partitioned` mode may assign queues to stable shards and allocate provider
capacity between them. It guarantees exact WDRR only within each shard and must
expose its bounded cross-shard skew and burst behavior. It is never an implicit
replacement for strict global fairness.
