# 0035 — Fenced outbox publication

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

Terminal transitions write events to PostgreSQL, but a publisher must deliver
them without holding a database transaction across an external transport call.
Multiple replicas may poll the same backlog, and a stalled publisher can outlive
its claim. An acknowledgement from that old claim must not mark a newer claim
as published.

## Decision

- A forward migration adds `claim_generation` and `claim_expires_at` to outbox
  rows. Existing unpublished rows remain immediately eligible. The migration
  is safe to replay on the same schema.
- `PostgresOutboxDispatcher::dispatch_one` claims at most one eligible
  unpublished row in creation order using `FOR UPDATE SKIP LOCKED`. PostgreSQL
  time determines claim expiry. A claim increments the row generation and
  commits before the application-supplied `OutboxPublisher` runs. The caller
  supplies a whole microsecond lease between one microsecond and 24 hours;
  there is no default.
- A successful transport call is acknowledged only if its generation is still
  current, the claim has not expired, and the row remains unpublished. A failed
  call leaves its claim until expiry so other eligible rows can progress. The
  event body and stable delivery ID are read from the committed row without
  re-encoding or applying a new-event body-size limit.
- A crash after transport acceptance and before acknowledgement, or a claim
  timeout during a slow publish, can repeat the same delivery ID. Consumers
  must deduplicate. `LeaseLost` reports a successful transport call that could
  not be acknowledged; it does not claim the transport was rolled back.

## Consequences and remaining work

The adapter performs one dispatch per call. The [runtime loop](0043-outbox-runner.md)
now provides configurable polling cadence and sequential publication lanes.
Poison-event handling, metrics, and retention policy remain open. Database tests
cover failure and retry after claim expiry, progress past a failed row,
durable acknowledgement, a publisher call outside the claim transaction,
and takeover of an expired claim.

See the [publisher boundary](0008-outbox-publisher-boundary.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
