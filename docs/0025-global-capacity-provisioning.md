# 0025 — Audited global capacity provisioning

Status: Accepted Milestone 2 implementation slice. Superseded by: none.

## Context

Admission requires a singleton global pending-capacity row. The partition
provisioner added by [decision 0024](0024-partition-policy-provisioning.md)
does not create it, and the existing audit table requires a partition key.
Global setup therefore still required raw SQL without a suitable audit scope.

## Decision

- A new forward SQLx migration adds an explicit `scope` to `scheduler_audit`.
  Existing rows receive `partition`; a check constraint requires either a
  complete partition key or a `global` scope with no partition key. The
  migration preserves existing audit rows and tolerates reapplication to the
  same schema.
- `GlobalCapacityProvision` validates an explicit positive limit that fits a
  PostgreSQL `BIGINT`. The adapter chooses no capacity default.
- `PostgresCapacityProvisioner` creates the singleton capacity row and one
  `global` audit entry in the same transaction. A matching retry returns
  `AlreadyPresent` without changing `pending_count` or adding another audit
  entry. A different limit returns `ConflictingCapacity`; it does not update
  the row. Concurrent first calls yield one creation.
- The caller supplies a bounded actor identifier. Authentication and
  authorization belong at the future administrative boundary. Changing an
  existing capacity limit is a separate audited policy mutation and is not
  implemented by this create-only operation.

## Consequences

Applications can bootstrap both required admission policy rows through
validated PostgreSQL adapters. Admission still rejects missing configuration.
An uncertain creation result can be resolved by retrying the same limit.
Neither provisioner alters existing scheduler counters or runtime state.

See the [admission schema decision](0021-postgres-admission-schema.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
