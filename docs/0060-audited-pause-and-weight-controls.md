# 0060 — Audited partition pause and queue weight controls

Status: Accepted Milestone 5 adapter slice.

## Context

Queue holds and scoped repairs already provide application-authorized operations.
Partitions also need an audited way to pause dispatch and resume it, and operators
need to change a queue's relative weight without rewriting WDRR credit or FIFO
state. The durable scheduling paths already recheck partition mode and weight.

## Decision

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

## Consequences

Applications can expose pause/resume and relative-share changes through supported
adapters instead of raw SQL. No authenticated router, drain control, provider or
user rate mutation, quota mutation, or default policy ranges are added. Lock wait
duration remains workload dependent. Milestone 4 lifecycle gaps and the remaining
Milestone 5 operations work retain their existing exit criteria.

Related: [queue hold](0049-audited-user-queue-hold.md),
[WDRR decisions](0020-pure-wdrr-decision-engine.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
