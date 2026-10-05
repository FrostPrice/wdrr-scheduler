# 0043 — Continuous outbox publisher runtime

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

The PostgreSQL dispatcher claims, publishes, and acknowledges one outbox
event per call. Applications need a stoppable polling loop without adding a
message transport or process lifecycle to the generic core or the durable
adapter crate. Tokio timing and shutdown coordination form a concrete runtime
dependency boundary.

## Decision

- Add `wdrr-scheduler-runtime` as a third workspace member. It depends on
  core ports and the PostgreSQL adapter; neither depends on runtime. This
  extends the initial two-crate graph in [0023](0023-cargo-workspace-boundaries.md).
- `OutboxRunner` repeatedly calls the existing one-event dispatcher. It
  immediately checks for another event after a publication, polls after a
  configurable idle delay, and waits a configurable retry delay after a
  publication failure, lost claim, database outage, or dispatch timeout.
  Corrupt durable rows and invalid leases stop the runner with an error.
- The caller supplies a whole-microsecond claim lease, a shorter dispatch
  timeout, positive poll delays, an application `OutboxPublisher`, and a Tokio
  watch shutdown signal. A shutdown waits for the current dispatch to finish
  or time out; a dropped signal sender also stops the loop. Applications may
  run several independent lanes for concurrency.
- A timed-out dispatch may already have reached the transport. PostgreSQL
  retains its claim until lease expiry, then retries the same committed body
  and delivery ID. The loop does not create a new event or acknowledge a
  timed-out claim.

Database tests cover retry after publication failure, acknowledgement before
shutdown, and a stalled publisher whose timed-out claim remains unpublished.

## Consequences and remaining work

The runtime can continuously drain durable outbox work while replicas share
the same claim fence. There is no bundled transport, executable service,
poison-event policy, retention policy, or provider worker loop. Applications
must choose timing values and make consumers idempotent by delivery ID.

See [outbox dispatch](0035-fenced-outbox-publication.md),
[publisher boundary](0008-outbox-publisher-boundary.md), and
[active design](0002-wdrr-scheduler-design.md).
