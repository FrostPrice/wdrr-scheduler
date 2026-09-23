# 0010 — Execution timing contract

Status: Accepted for the Milestone 1 worker-timing slice. Superseded by: none.

## Context

An external attempt must not be allowed to run indefinitely under a finite
job lease. Workers also need a maximum lifetime so repeated renewals cannot
extend a lease without bound. The repository has no worker or lease storage
yet, and Milestone 0 has not chosen deployment-specific durations.

## Decision

- `ExecutionTiming` carries a positive provider-request timeout, initial job
  lease duration, and maximum lifetime measured from initial lease creation.
- The request timeout must be strictly shorter than the initial lease
  duration. The initial lease duration may equal, but cannot exceed, the
  maximum lifetime; equality means no extension beyond the initial lease.
- No duration default or safety margin is hard-coded. Milestone 0 must set
  operational bounds and account for attempt-start latency, cancellation,
  network delay, renewal cadence, and clock uncertainty.
- Future lease deadlines and expiry checks use PostgreSQL server time, not a
  replica's wall clock. A worker must enforce the request timeout; this value
  type alone does neither. A current lease token is still required for
  completion and renewal.

## Consequences

Adapters can validate a basic timing relationship without choosing an async
runtime. This check does not prove that a provider call finishes before lease
expiry: pauses, slow cancellation, and uncertain external outcomes remain
possible. The future worker and repository must test renewal bounds, timeout
enforcement, lease takeover, and stale-token rejection. Numeric duration
limits and database representation remain Milestone 0 and schema decisions.

See the [active design](0002-wdrr-scheduler-design.md),
[handler boundary](0007-application-handler-boundary.md), and
[milestone plan](0003-implementation-plan.md).
