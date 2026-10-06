# 0041 — Leased cancellation recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

An application cancellation request on a started leased job blocks completion,
but it does not release an active worker's reservation. The job
must eventually leave the FIFO even if that worker disappears. A started
attempt may have reached an external provider, so the terminal event cannot
claim that the call was undone.

## Decision

- `LeasedCancellationRecoveryRepository::recover_requested` scans at most a
  bounded number of leased jobs with `cancellation_requested` and an expired
  worker lease. It accepts one application-encoded cancellation event and
  `OutboxLimits` for the batch. Business deadline and attempt count do not
  override an explicit cancellation request in this path.
- PostgreSQL discovers candidates without locks and rechecks each under
  global capacity, partition, user queue, and job locks. It verifies the
  discovered lease token, request flag, expired lease, FIFO head, and exact
  counters. Started claims and unstarted requests persisted before
  [0050](0050-prompt-unstarted-cancellation.md) both qualify.
- In one transaction it marks the job `cancelled`, clears its lease, advances
  FIFO, decrements user, partition, and global pending counts, releases one
  in-flight reservation and any unstarted reservation, and writes a
  deterministic outbox event and audit row. The earlier request audit retains
  the application actor and reason. Competing reapers are once-only, and an
  outbox failure rolls back the terminal transition.
- This path shares the lock order and terminal counter transaction with
  exhausted-attempt failure and leased deadline expiry. Their eligibility,
  terminal states, and audit actions remain distinct.

## Consequences and remaining work

Requested leased cancellations have a bounded terminal path after lease
expiry. A started attempt's external result remains uncertain, so consumers
must interpret the application event accordingly. A live worker can now
[acknowledge a request](0051-started-cancellation-acknowledgement.md) after a
non-success result. Optional lifecycle-version checks and application-issued
expiry remain open.

See [application cancellation request](0040-application-cancellation-request.md),
[leased deadline expiry](0039-leased-deadline-expiry.md), and
[active design](0002-wdrr-scheduler-design.md).
