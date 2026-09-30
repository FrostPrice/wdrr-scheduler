# 0030 — Prompt prestart decline

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

The [claim adapter](0028-fenced-postgres-claim.md) reserves provider capacity
before the [attempt-start marker](0029-fenced-attempt-start.md). A blocked
worker needs to return its unstarted lease promptly rather than hold capacity
until expiry.

## Decision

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

## Consequences and remaining work

The adapter is callable by a future worker when attempt start is blocked.
Handoff expiry recovery is implemented in [decision 0031](0031-unstarted-handoff-recovery.md).
Terminal cancellation and business expiry are separate transitions. The
adapter does not start provider calls or implement
a worker loop. PostgreSQL tests verify once-only release, no rate charge,
credit refund, and refusal after a marker.

See the [bounded handoff policy](0017-unstarted-lease-handoff-proposal.md)
and [active design](0002-wdrr-scheduler-design.md).
