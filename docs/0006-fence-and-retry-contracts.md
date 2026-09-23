# 0006 — Fence and retry value contracts

Status: Accepted for the next Milestone 1 contract slice. Superseded by: none.

## Context

The initial core contracts did not yet include the coordinator fence or retry
policy named in the milestone plan. PostgreSQL coordination and worker retry
transitions are not implemented. Milestone 0 still owns retry timing, jitter,
failure classification, and deployment limits.

## Decision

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

## Consequences

Adapters can exchange typed fence generations and validated attempt budgets
without choosing a database implementation or retry algorithm. Schema
constraints must preserve these bounds. No coordinator lease, job retry,
backoff, or external execution behavior is implemented by this document or
its accompanying types.

See the [active design](0002-wdrr-scheduler-design.md),
[initial core contracts](0005-core-contracts.md), and
[milestone plan](0003-implementation-plan.md).
