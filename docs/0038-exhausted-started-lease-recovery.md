# 0038 — Exhausted started-lease recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

An expired started lease has an uncertain external result. Once its started
attempt count reaches the configured budget, retry cannot release its permit
or unblock the user FIFO. A terminal transition must also record a durable
application delivery intent.

## Decision

- `ExhaustedLeaseRecoveryRepository::fail_exhausted` scans a bounded number of
  expired started leases whose attempt count reaches a caller-supplied
  `RetryPolicy`. It only selects jobs with an unelapsed business deadline and
  no cancellation request. The application supplies one opaque failure event
  and `OutboxLimits` for the batch.
- PostgreSQL rechecks each candidate under global capacity, partition, user
  queue, and job locks in that order. It checks the discovered lease token,
  current FIFO head, attempt marker, budget, deadline, and counters. It marks
  the job `failed`, clears the lease, advances FIFO, releases the partition
  in-flight reservation, decrements user, partition, and global pending
  counts, and writes a deterministic outbox delivery and audit row in one
  transaction. A deadline crossing during the write rolls the transaction
  back so leased-deadline expiry can handle it.
- Competing reapers are once-only. A late worker cannot complete with the
  cleared token. Outbox failure rolls the entire terminal transition back.

## Consequences and remaining work

This closes the exhausted-budget case after a started lease expires. Leased
business expiry is handled by [0039](0039-leased-deadline-expiry.md).
Cancellation and insufficient-window recovery are now separate implemented
paths. Application retry policy remains caller-owned. The event body
is application encoded; the scheduler does not infer an external outcome.

See [started-lease retry recovery](0037-started-lease-retry-recovery.md),
[terminal failure completion](0034-terminal-failure-completion.md), and
[active design](0002-wdrr-scheduler-design.md).
