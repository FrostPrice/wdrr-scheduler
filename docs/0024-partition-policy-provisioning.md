# 0024 — Create-only partition policy provisioning

Status: Accepted Milestone 2 implementation slice. Superseded by: none.

## Context

The admission adapter requires a partition policy row, but previously only
tests and operators could create one with raw SQL. The initial schema already
contains its policy fields and an audit table. Milestone 0 has not selected
deployment-wide numeric defaults, so the adapter must require explicit values.

## Decision

- `PostgresPartitionProvisioner` creates an initial partition policy from a
  validated `PartitionProvision`. The caller supplies the partition key,
  default weight, WDRR bounds, user-rate scope and interval, provider interval
  and concurrency, inline payload limit, quotas, and unstarted capacity.
  Values must fit their PostgreSQL columns and preserve the schema's
  cross-field bounds. No policy or capacity defaults are chosen.
- The operation is create-only. It inserts the row and an audit record in one
  transaction. The actor is a nonempty, bounded caller-supplied identifier;
  the eventual authenticated administrative boundary must establish that
  identity before calling this adapter.
- A retry under the same key and identical initial policy returns
  `AlreadyPresent` without changing runtime state or adding another audit
  record. A different policy under that key returns `ConflictingPartition`.
  Existing mode, counters, coordinator state, and queue state are never reset.
  Concurrent first calls resolve to one creation and matching retries.
- This does not provision the singleton global capacity row or update an
  existing policy. [Decision 0025](0025-global-capacity-provisioning.md)
  provides a separately audited global setup operation. Policy mutations and
  authenticated administration remain later work.

## Consequences

Applications can provision an initial partition without embedding schema SQL.
An uncertain commit can be resolved by retrying the same policy: a matching
row confirms creation, while a conflict requires operator review. The audit
record covers successful creation; a no-op retry is not a new mutation.

See the [admission schema decision](0021-postgres-admission-schema.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
