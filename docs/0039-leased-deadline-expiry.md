# 0039 — Leased business-deadline expiry

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

The unleased expiry reaper cannot release a job whose worker lease may still
be active. A business deadline can pass while a claim is unstarted or after an
attempt marker. The deadline must eventually advance FIFO, free all durable
reservations, and produce one application event.

## Decision

- `LeasedExpiryRepository::expire_due` takes a bounded batch limit, an
  application-encoded expiry event, and `OutboxLimits`. It considers leased
  jobs only after both their business deadline and worker lease have elapsed.
  A cancellation request is left for the separate cancellation transition.
- PostgreSQL discovers due jobs without locks and rechecks each candidate
  under global capacity, partition, user queue, and job locks. It verifies
  the discovered lease token, FIFO head, current deadlines, counters, and
  cancellation flag. Started and unstarted claims both qualify.
- The transaction marks the job `expired`, clears lease fields, advances FIFO,
  decrements user, partition, and global pending counts, releases one
  in-flight reservation and, for an unstarted claim, one unstarted reservation.
  It writes one deterministic outbox event and audit row. Competing reapers
  and late workers cannot repeat the transition. An outbox failure rolls back
  all state changes.
- Leased deadline expiry and exhausted-attempt failure share the terminal
  transaction's lock and counter path. Their eligibility, terminal state,
  and audit action remain distinct.

## Consequences and remaining work

The scheduler now has bounded deadline expiry for leased and unleased jobs.
An external result remains uncertain after a started lease expires, so the
application must reconcile or deduplicate the event as appropriate. Explicit
cancellation, application-issued expiry, insufficient retry-window recovery,
and the worker loop remain open.

See [unleased expiry](0036-unleased-expiry.md),
[exhausted-lease recovery](0038-exhausted-started-lease-recovery.md), and
[active design](0002-wdrr-scheduler-design.md).
