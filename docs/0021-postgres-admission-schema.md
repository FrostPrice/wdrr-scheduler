# 0021 — PostgreSQL admission schema and transaction

Status: Accepted Milestone 2 implementation slice. Superseded by: none.
Payload comparison after scrubbing amended by [0084](0084-bounded-payload-retention.md).

## Context

The [active design](0002-wdrr-scheduler-design.md) described logical tables and
an idempotent admission transaction, but the repository had no durable state.
A concrete schema is needed before claims and lifecycle transitions can be
implemented and tested.

## Decision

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

## Consequences and remaining work

The singleton capacity lock serializes admission globally. This is a simple
correctness boundary for job-ID uniqueness and exact global quota; claim and
attempt-start paths will use partition-local locks and do not inherit that
admission bottleneck. Representative admission throughput and query plans
still need Milestone 2 measurement. Create-only partition policy provisioning
is now covered by [decision 0024](0024-partition-policy-provisioning.md).
Global-capacity provisioning is covered by
[decision 0025](0025-global-capacity-provisioning.md). Policy mutation,
tracing, user-policy checks, and retention behavior remain open. The schema
reserves fields for claims, leases, rates, and lifecycle transitions, but those
paths are not implemented by this slice.

See the [milestone plan](0003-implementation-plan.md) and
[admission boundary](0011-admission-repository-boundary.md).
