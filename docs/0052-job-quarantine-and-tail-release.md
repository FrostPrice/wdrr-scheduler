# 0052 — Job quarantine and tail release

Status: Accepted implementation slice.

## Context

A queue hold blocks an entire user FIFO without changing its pending quota.
Operators also need to sideline one unleased job while allowing later jobs in
the same FIFO to proceed. Reusing the original sequence on release would let
that job overtake work admitted after quarantine.

## Decision

The core exposes a transport-neutral quarantine command with stable job ID,
actor, and reason. The PostgreSQL adapter sidelines only `pending` or
`retry_wait` jobs. It locks global capacity, partition, user queue, then job;
updates the job, FIFO head, and all pending counts; and writes one bounded
outbox event and audit row in the same transaction. A leased job returns
`Leased` without changing state. Repeating quarantine returns the original
delivery ID and transition version without another event.

Release requires a new caller-supplied job ID, application reference, and
business deadline. The adapter copies the sidelined job's partition, user,
cost, and payload into a linked successor at the current FIFO tail. It
checks the current policy and pending quotas, advances the queue sequence, and
writes an audit row in one transaction. A unique source link permits only one
successor. Repeating release with the same ID, application reference, and
deadline is idempotent; changing one of them is a conflict. The successor
begins in `pending` with no inherited attempts, rate charges, or lease. It is
a new logical execution. No release event is emitted.

## Consequences

Quarantine frees pending capacity and advances only an affected head. Release
returns a job to the current tail without violating existing FIFO order. The
application still owns authorization and supplies the event body. Leased
quarantine requests, quarantine retention limits, and payload scrubbing remain
separate work.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[audited queue hold](0049-audited-user-queue-hold.md).
