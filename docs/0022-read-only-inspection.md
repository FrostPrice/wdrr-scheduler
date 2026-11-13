# 0022 — Read-only partition and user-queue inspection

Status: Accepted Milestone 2 implementation slice; extended by [0061](0061-job-and-delivery-inspection.md).

[0069](0069-partition-operational-diagnostics.md) extends inspection with partition
health and bounded active-queue pages, including held queues.

## Context

The [active design](0002-wdrr-scheduler-design.md) calls for durable partition
summaries and user-queue inspection. Admission now writes the underlying
PostgreSQL state, but the crate had no supported way to read it without raw
SQL. Inspection needs a bounded surface before an administrative API exists.

## Decision

- The core exposes an object-safe, read-only `InspectionRepository` port.
  `PostgresInspectionRepository` reads authoritative PostgreSQL rows without
  taking row locks or mutating state. It does not use Redis or an in-memory
  projection.
- Partition listing uses stable `(namespace, tenant, provider)` keyset
  continuation with a validated limit of 1–100. Each statement sees one
  PostgreSQL snapshot. Multiple pages are not a frozen snapshot, so concurrent
  policy changes or admissions may change later pages.
- A partition summary exposes mode, user-rate scope, pending quota use,
  concurrency reservations, and coordinator fence/expiry. A direct user-queue
  lookup exposes weight, bounded credit, ring position, hold, pending count,
  and the stored FIFO head's ID, state, cost, readiness, and deadline. It does
  not return payload bytes, payload references, or original-user identity.
- A queue with pending work but no matching head job, or with a terminal head,
  returns a sanitized `InconsistentState` result. Storage errors return a
  sanitized `Unavailable` result. Inspection reports committed state; it does
  not repair it or decide claim eligibility.

## Consequences and remaining work

The port supports diagnostic reads without granting mutation capability.
[Job and delivery inspection](0061-job-and-delivery-inspection.md) now adds
separate point and bounded-history ports on the same PostgreSQL adapter. An
authenticated management API and its authorization policy remain Milestone 5
work. Milestone 2 still needs explicit policy provisioning, additional
admission validation, and representative query-plan measurements. A future
claim engine must maintain the head and counters atomically and verify them
under its own locks; inspection is not a claim precondition.

See the [admission schema decision](0021-postgres-admission-schema.md) and
[milestone plan](0003-implementation-plan.md).
