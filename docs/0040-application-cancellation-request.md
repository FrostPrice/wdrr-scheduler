# 0040 — Application cancellation request

Status: Accepted Milestone 4 implementation slice; lease behavior amended by
[0050](0050-prompt-unstarted-cancellation.md) and
[0051](0051-started-cancellation-acknowledgement.md). Superseded by: none.

## Context

An application needs an idempotent command to stop queued work. It can
terminalize an unleased job immediately, but a leased job may already be in
an external call. Its active reservation cannot be released on the command
alone.

## Decision

- `CancellationRepository::cancel` accepts a stable job ID, validated actor
  ID and reason code, application-encoded cancellation event, and
  `OutboxLimits`. This slice does not add an optional expected lifecycle
  version; that remains part of later command-policy work.
- PostgreSQL discovers the job's partition and queue, then locks global
  capacity, partition, queue, and job in that order and revalidates identity.
  For `pending` or `retry_wait`, cancellation marks `cancelled`, advances the
  FIFO only if this job was its head, decrements user, partition, and global
  pending counts, and inserts one deterministic outbox event and audit row in
  the same transaction. A repeat returns the committed delivery ID and
  transition version. A competing terminal outcome is reported without a
  second transition.
- For a started `leased` job, the command sets `cancellation_requested` and
  writes one audit row. A repeat returns `AlreadyRequested`. The lease, FIFO,
  and reservations remain until a worker or recovery transition safely
  resolves them; the command does not claim the provider call was stopped.
  Attempt-start, failure-completion, and retry guards reject a requested job;
  confirmed success can now win as described in
  [0051](0051-started-cancellation-acknowledgement.md). An
  unstarted lease now follows the immediate terminal path in
  [0050](0050-prompt-unstarted-cancellation.md).
- Audit records retain the generic actor and reason code. Event bodies remain
  application owned, bounded, and opaque to the scheduler.

## Consequences and remaining work

Unleased cancellation is terminal and idempotent. As amended by
[0050](0050-prompt-unstarted-cancellation.md), an unstarted lease can also be
terminalized immediately. A started leased cancellation is a
durable request whose terminal transition and outbox event are handled by
[0051](0051-started-cancellation-acknowledgement.md) after a non-success
worker result or [0041](0041-leased-cancellation-recovery.md) after lease
expiry. Optional lifecycle-version checks, application-issued expiry, and
retry policy remain open.

See [active design](0002-wdrr-scheduler-design.md),
[unleased expiry](0036-unleased-expiry.md), and
[leased deadline expiry](0039-leased-deadline-expiry.md).
