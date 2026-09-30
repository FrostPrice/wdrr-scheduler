# 0031 — Expired unstarted handoff recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

A worker may disappear after [claim](0028-fenced-postgres-claim.md) but before
[attempt start](0029-fenced-attempt-start.md). Its unstarted reservation cannot
remain until the longer job lease expires. [Decision 0017](0017-unstarted-lease-handoff-proposal.md)
requires recovery at the nonrenewable handoff deadline.

## Decision

- `HandoffRecoveryRepository::recover_expired` scans at most a caller-supplied
  positive number of expired, unstarted leases in handoff-deadline order.
  Discovery is a read-only candidate lookup backed by a partial index.
- Each candidate uses the same release transaction as prompt decline. It
  locks the partition, user queue, and job in that order, then rechecks the
  token, absence of an attempt marker, and handoff deadline using PostgreSQL
  time. It returns the FIFO head to pending, invalidates the token, releases
  both reservations once, refunds bounded WDRR credit, and records any
  truncation in the audit trail. Concurrent reapers or a late worker cannot
  repeat the release or start a provider call with the old token.
- The scan excludes cancellation requests and elapsed business deadlines.
  Those jobs require terminal lifecycle transitions that will update FIFO,
  quotas, audit, and outbox together. This slice does not process them.
  Started attempts also require separate lease recovery because their
  external result is uncertain and their rate slots cannot be refunded.

## Consequences and remaining work

This adapter can be polled by a future worker or recovery loop. It does not
schedule itself. A batch can contain fewer recovered jobs than scanned rows
when another actor wins a race; the next poll resumes from current database
state. PostgreSQL tests cover bounded scans, concurrent reapers, late-worker
fencing, and refusal to recover started attempts. Terminal and post-start
recovery remain open.

See the [active design](0002-wdrr-scheduler-design.md) and
[prestart decline](0030-prestart-decline.md).
