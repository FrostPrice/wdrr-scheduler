# 0034 — Terminal failure completion

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

A started attempt can return a definitive failure that must end the job. The
transition needs the same lease fencing, FIFO advancement, exact counters, and
outbox atomicity as successful completion.

## Decision

- `FailureCompletionRepository::complete_failure` accepts a `StartedAttempt`,
  an application-encoded `FailureEvent`, and `OutboxLimits`. The application
  chooses the event type, version, and opaque body. This operation is for a
  terminal failure; retryable results require a separate retry transition.
- PostgreSQL uses the same locked completion path as success and writes state
  `failed` and audit action `job_failed`. It checks current token, start marker,
  FIFO head, cancellation, business deadline, and lease validity. It clears
  the reservation, advances the FIFO, decrements pending and in-flight counts,
  and inserts one deterministic outbox event in the transaction.
- A repeated failure returns its committed delivery ID and transition version.
  A success call after failure, or a failure call after success, returns
  `StaleLease` and cannot insert a second event.

## Consequences and remaining work

The same outbox event and delivery ID are available after an uncertain commit.
The application must choose a generic, public-safe event body and deduplicate
delivery by ID. Retry policy, retry waits, cancellation, expiry, post-start
lease recovery, and publication remain separate Milestone 4 work.

See [successful completion](0033-success-completion-outbox.md), the
[outbox boundary](0008-outbox-publisher-boundary.md), and the
[milestone plan](0003-implementation-plan.md).
