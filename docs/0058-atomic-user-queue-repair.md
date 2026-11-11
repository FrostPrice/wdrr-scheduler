# 0058 — Atomic user-queue repair

Status: Accepted implementation slice.

## Context

The read-only queue check detects head and pending-count drift. The existing
head repair refuses count drift, and partition/global counter repairs do not
correct individual user queues. A head and count can both be wrong, including
a queue incorrectly recorded as empty.

## Decision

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

## Consequences

Operators can correct both queue fields without feeding an earlier read-only
snapshot back into a write. The partition lock excludes normal queue writers
while verification and correction run. Work is bounded by sampled jobs; lock
wait duration remains workload dependent. Other scopes require their own checks
and repairs. This command does not establish cross-scope consistency, repair
sequence allocators, quarantine jobs, or provide an authenticated management API.

Related: [head repair](0053-scoped-fifo-head-repair.md),
[counter repair](0057-scoped-counter-repair.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
