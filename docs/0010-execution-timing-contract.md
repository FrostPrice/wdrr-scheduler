# 0010 — Execution timing contract

Status: Accepted for the Milestone 1 worker-timing slice. Superseded by: none.

Amended by [0081](0081-application-timeouts-and-handler-budget.md) for
application timeout ownership and the handler-budget naming contract.

## Context

An external attempt must not be allowed to run indefinitely under a finite
job lease. Workers also need a maximum lifetime so repeated renewals cannot
extend a lease without bound. The repository now stores leases and their
claim-time maximum deadline; the single-claim worker now exists, and Milestone 0 has not
chosen deployment-specific durations.

## Decision

- `ExecutionTiming` carries a positive handler execution timeout, initial job
  lease duration, and maximum lifetime measured from initial lease creation.
- The handler timeout must be strictly shorter than the initial lease
  duration. The initial lease duration may equal, but cannot exceed, the
  maximum lifetime; equality means no extension beyond the initial lease.
- No duration default or safety margin is hard-coded. Milestone 0 must set
  operational bounds and account for attempt-start latency, cancellation,
  network delay, renewal cadence, and clock uncertainty.
- Lease deadlines and expiry checks use PostgreSQL server time, not a
  replica's wall clock. The [single-claim worker](0044-claimed-job-execution.md)
  enforces the handler execution timeout;
  this value type alone does not. A current lease token is required for
  renewal and future completion.

## Consequences

Adapters can validate a basic timing relationship without choosing an async
runtime. This check does not prove that a provider call finishes before lease
expiry: pauses, slow cancellation, and uncertain external outcomes remain
possible. The PostgreSQL renewal adapter tests the persisted maximum and stale
token; the runtime worker tests timeout enforcement, while broader takeover
races remain milestone work.
Numeric duration ranges remain Milestone 0 decisions.

See the [active design](0002-wdrr-scheduler-design.md),
[handler boundary](0007-application-handler-boundary.md), and
[milestone plan](0003-implementation-plan.md).
