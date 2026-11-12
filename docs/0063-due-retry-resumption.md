# 0063 — Due retry resumption through fenced claims

Status: Accepted correctness fix.

## Context

Live worker retry and started-lease recovery persist `retry_wait` with a future
`ready_at`, release the lease, and retain the FIFO head. The active design makes
that head eligible again once its delay has elapsed. Ring preparation and claim
previously accepted only `pending`, and no automatic promotion path existed.
The old ring fixture manually changed retry state to resume its head, masking
this gap in continuous execution.

## Decision

Treat `pending` and `retry_wait` identically for head readiness after PostgreSQL
time reaches `ready_at`. Preparation still refuses holds, cancellation requests,
elapsed business deadlines, and leased heads. The fenced claim transaction
rechecks state and readiness under normal locks and changes a due retry directly
to `leased` with its normal WDRR debit, reservation, and transition version.
Its final SQL predicate also permits only those two due unleased states.

No separate promotion transaction is introduced. Existing attempt count, pending
quota, FIFO position, rate slots, and retry event policy remain intact. A fresh
lease token fences the new handoff; attempt start charges the next attempt and
both rate slots only after its existing checks. A delay moved into the future
after preparation makes the candidate stale. An old worker cannot start using
the previous lease.

## Consequences

Due live and recovered retries can resume in continuous dispatch without manual
SQL promotion. Future retries remain blocked and other users can still progress.
This corrects implementation against the existing readiness contract; it adds
no retry-delay defaults, failure classification, or exactly-once execution claim.

Related: [worker retry](0042-worker-retry.md),
[started-lease recovery](0037-started-lease-retry-recovery.md),
[fenced claim](0028-fenced-postgres-claim.md), and
[active design](0002-wdrr-scheduler-design.md).
