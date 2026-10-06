# 0037 — Expired started-lease retry recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

An attempt whose worker lease expires after its start marker has an uncertain
external result. Its in-flight reservation must not remain held forever, while
the job must retain its FIFO position if another attempt is allowed.

## Decision

- A bounded PostgreSQL adapter discovers expired started leases with remaining
  attempt budget, no cancellation request, and an unelapsed business deadline.
  The caller supplies a positive retry delay and a `RetryPolicy`. This slice
  does not define failure classification, backoff, or jitter defaults.
- Each candidate is rechecked under partition, queue, and job locks. The job
  must still be the FIFO head, have the same lease token, and have a started
  marker. Recovery moves it to `retry_wait` with `ready_at` after database time
  and before its business deadline, clears lease fields, increments transition
  version, and releases one partition in-flight reservation. Pending quota,
  attempt count, and FIFO head remain unchanged. An audit row records recovery.
- Concurrent reapers are once-only through the row locks and token check.
  The old worker cannot complete through its former token. Jobs with exhausted
  attempts, elapsed deadlines, cancellation, or insufficient time for the
  supplied delay remain for separate terminal lifecycle recovery. Exhausted
  attempts are handled by [0038](0038-exhausted-started-lease-recovery.md),
  and insufficient retry windows by [0048](0048-insufficient-retry-window-recovery.md).

## Consequences and remaining work

This transition is safe to run repeatedly but is only one part of post-start
recovery. Terminal recovery, application-driven retry, a worker loop, and
operational retry timing policy remain open.

See [active design](0002-wdrr-scheduler-design.md),
[retry value contract](0006-fence-and-retry-contracts.md), and
[milestone plan](0003-implementation-plan.md).
