# 0068 — Audited unstarted capacity control

Status: Accepted implementation contract for Milestone 5.
Amends the claim-cap comparison in [0028](0028-fenced-postgres-claim.md) and
extends [0067](0067-partition-operational-controls.md).

## Context

Concurrency updates retain the unstarted cap as their minimum permitted value.
Changing that cap still requires raw SQL. Claim currently requires exact equality
between its caller-supplied cap and stored policy, so changing the durable cap
would stop a runner using an older configuration rather than apply a safe bound.

## Decision

An application-authorized setter changes one partition's positive unstarted cap
under the normal partition writer lock. The requested value must fit a PostgreSQL
integer, not exceed current provider concurrency, and not be below the current
unstarted reservation count. Busy decreases return a structured refusal; callers
may retry after attempt start, decline, cancellation, or recovery releases those
reservations. No existing lease or handoff deadline is revoked or changed.

Persist a dedicated positive unstarted-capacity policy version initialized to one.
Each actual change increments it once and audits old/new caps and versions with
actor and reason in the same transaction. Missing partitions, no-ops, validation
refusals, and version exhaustion do not mutate policy or audit. Audit failure
rolls back the update. A separate read-only inspection port exposes caps, counts,
and this version without authorizing execution. Concurrency and rate-policy
versions remain independent.

Claims use `min(stored max_unstarted, caller HandoffLimits.max_unstarted)` as their
capacity ceiling, under the partition lock and in the final reservation update.
A lower stored cap applies immediately without refreshing the caller. A lower
caller cap remains a conservative bound after a stored increase; raising that
caller bound requires application configuration refresh. The stored cap remains
the global ceiling across all replicas; a smaller caller bound also compares
against the shared count, not a process-local count. Timing validation, WDRR,
FIFO, rate authorization, and coordinator/token fencing retain their contracts.

Older claim writers reject a changed cap on mismatch and remain safe, but their
runners may stop until reconfigured or upgraded. Deploy compatible claim writers
before relying on live cap reconfiguration. No timing/default policy, worker pool,
HTTP router, or user-rate mutation is introduced.

## Acceptance checklist

- Public object-safe mutation and inspection ports with structured refusals.
- Fresh migration, upgrade, replay, catalog shape, and audit validation.
- Serialized setters, busy/over-concurrency refusals, no-op, overflow, rollback,
  and read-only inspection with sanitized errors.
- Claims enforce both stale larger caller caps and smaller caller caps without
  failing solely because the stored value changed.
- Existing leases start/release normally; lowering the cap then concurrency
  preserves all reservations and prevents new claims beyond either ceiling.

## Consequences

Operators can lower the unstarted cap and then the concurrency maximum through
supported adapters. A busy decrease waits for existing handoffs to progress;
it does not rewrite their leases or silently change the schema's count bounds.
A conservative caller configuration can reduce utilization until refreshed.
Numeric operational ranges, shared user-rate updates, and management HTTP remain
separate work.
