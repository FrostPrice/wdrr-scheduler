# 0036 — Unleased job expiry

Status: Accepted Milestone 4 implementation slice; extended by [0059](0059-application-and-partition-expiry.md).

## Context

A business deadline can pass after admission, including while a job waits
behind another FIFO head. Pending quota must be released and an application
event written once. An active worker lease may have contacted a provider, so
its expiry needs a separate uncertainty policy.

## Decision

- `ExpiryRepository::expire_due` accepts a positive bounded batch limit, one
  application-encoded event for the batch, and `OutboxLimits`. Each outbox
  envelope includes its own job ID and transition version. The caller chooses
  the event type, payload version, and opaque body.
- PostgreSQL discovers due `pending` and `retry_wait` jobs in deadline order.
  Each candidate is rechecked using database time under the global capacity,
  partition, queue, and job locks. A competing claim, completion, or reaper
  may win; such a candidate is skipped without changing state.
- Expiry marks a job terminal, advances the FIFO head only when that job was
  the head, decrements queue, partition, and global pending counts once, and
  inserts a deterministic outbox event and audit row in the same transaction.
  It does not change in-flight reservations because it never touches leased
  work. An empty queue loses its remaining deficit and funded-visit marker.
- Each candidate commits independently so the batch does not hold shared
  locks while it scans other jobs. A later candidate's error may follow
  earlier committed expiries; rerunning the operation is safe.

## Consequences and remaining work

The reaper can remove an expired non-head job without allowing later work to
overtake the current head. Database tests cover FIFO movement, exact counters,
leased-job exclusion, outbox failure rollback, and competing reapers. Expiry
of leased work is handled by [0039](0039-leased-deadline-expiry.md).
Application-issued single-job and partition-scoped expiry now share this
transaction as described in [0059](0059-application-and-partition-expiry.md).

See the [active design](0002-wdrr-scheduler-design.md),
[transactional outbox](0033-success-completion-outbox.md), and
[milestone plan](0003-implementation-plan.md).
