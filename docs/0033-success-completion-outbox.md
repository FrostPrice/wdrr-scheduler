# 0033 — Successful completion and transactional outbox

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

After [attempt start](0029-fenced-attempt-start.md), a successful external
result still needs a durable, token-fenced transition. Releasing the lease
without advancing the user FIFO, exact pending counters, and the outbox in
one commit would lose work or publish an event for an uncommitted result.

## Decision

- `SuccessCompletionRepository::complete_success` accepts the started attempt,
  an application-encoded `SuccessEvent`, and validated `OutboxLimits`. The
  event type, payload version, and opaque body remain application supplied.
  The adapter checks body size before inserting a new event; it does not log
  or interpret the body.
- The PostgreSQL transaction locks global capacity, partition, user queue,
  and job in that order. It verifies the current worker token, committed
  attempt marker and count, FIFO head, lease, business deadline, and absence
  of a cancellation request. A late or stale worker cannot complete the job.
- A successful transition marks the job succeeded, clears its lease fields,
  advances the queue to the next active sequence, resets credit if the queue
  becomes empty, decrements user, partition, global, and in-flight counters,
  and inserts one outbox row and audit entry. A final database-time check
  rolls back the transaction if the lease or business deadline passed during
  its writes.
- The delivery ID is a SHA-256 digest of a domain-separated job ID and
  transition version. It is stable and fits the public identifier bound.
  Outbox `(job_id, transition_version)` is unique. A repeated completion
  returns the committed delivery ID and version without another state change
  or outbox row. An uncertain commit can be resolved through that readback.

## Consequences and remaining work

PostgreSQL tests cover FIFO advancement, exact counters, concurrent duplicate
completion, stale and unstarted attempts, body-size rejection, outbox failure
rollback, delayed outbox writes, cancellation, and business expiry. This
slice handles success only. Retry, terminal failure, cancellation, expiry,
post-start lease recovery, outbox publication and acknowledgement, and the
worker loop remain open. External calls still occur outside transactions;
no exactly-once execution guarantee is implied.

See the [outbox boundary](0008-outbox-publisher-boundary.md),
[body limit](0009-outbox-body-limit-contract.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
