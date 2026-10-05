# 0008 — Outbox publisher boundary

Status: Accepted for the Milestone 1 outbox-port slice. Superseded by: none.

## Context

The scheduler needs a transport-neutral way to deliver committed lifecycle
events. Delivery can succeed while the process crashes before marking the
outbox row published. The public port must preserve a stable deduplication key
without making a broker or cache authoritative.

## Decision

- `OutboxEnvelope` carries a bounded opaque `DeliveryId`, job ID, positive
  database-bounded transition version, bounded event-type identifier, nonzero
  payload-format version, and opaque bytes. It deliberately does not implement
  `Debug`, to avoid accidentally formatting event bodies into logs.
- The terminal completion repository creates the envelope and a deterministic delivery ID in
  the same PostgreSQL transaction as the job transition. The same committed
  envelope and ID are reused for every publication attempt.
- `OutboxPublisher` is an object-safe asynchronous application port. It sends
  outside a PostgreSQL transaction using an application-chosen transport.
  `Ok(())` means the transport accepted the delivery; a separate durable step
  marks the row published. A sanitized error code leaves the row pending.
- A crash after transport acceptance but before the durable mark can produce
  another delivery with the same ID. Consumers must deduplicate by delivery
  ID. The port promises neither exactly-once delivery nor consumer processing.

## Consequences

The core has no broker dependency. The [body limit contract](0009-outbox-body-limit-contract.md)
provides structural validation for new events, but the numeric limit remains
a Milestone 0 decision. Event catalog, body encoding, sensitive-data limits,
delivery retry/poison policy, and other lifecycle events remain later work.
The PostgreSQL schema and terminal completions insert durable outbox rows.
The [dispatch adapter](0035-fenced-outbox-publication.md) claims, publishes,
and acknowledges one row at a time. The [runtime loop](0043-outbox-runner.md)
adds continuous polling and caller-configured delays. Poison-event policy
remains application work.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
