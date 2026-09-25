# 0023 — Cargo workspace boundaries

Status: Accepted for the workspace restructure. Superseded by: none.

## Context

The single `wdrr-scheduler` crate now contains transport-neutral contracts,
pure WDRR policy, PostgreSQL migrations and queries, and integration-test
infrastructure. Its production dependency graph includes SQLx and Chrono even
for consumers that only need the contracts. The root `src/` also mixes model,
policy, port, and database files. Keeping these as internal modules would
organize files but would not isolate PostgreSQL dependencies or migration and
test ownership. The [workspace guide](../.github/agent-guides/workspace.md)
identifies this concrete boundary as a reason to split.

## Decision

- Use one Cargo workspace with three members and one root lockfile:
  `wdrr-scheduler-core` owns generic model, policy, and ports;
  `wdrr-scheduler-postgres` owns migrations, SQLx admission and inspection,
  and database integration tests; the existing `wdrr-scheduler` package is a
  small compatibility facade.
- Organize core source under `model/`, `policy/`, and `ports/`. Keep module
  paths internal and continue to reexport the existing public contracts from
  `wdrr_scheduler`. Keep `wdrr_scheduler::{PostgresAdmissionRepository,
  PostgresInspectionRepository, migrate_postgres}` available through the
  facade. Applications may depend directly on the smaller core crate when
  they do not need PostgreSQL.
- Dependencies point from facade to PostgreSQL and core, and from PostgreSQL
  to core. The core crate has no SQLx, Chrono, PostgreSQL, Redis, HTTP, or
  application-domain dependency. The PostgreSQL crate has no dependency on
  the facade, so the graph remains acyclic.
- Keep the small consumer-facing and WDRR reference tests at the facade.
  Move PostgreSQL migrations, fixtures, and database integration tests to the
  PostgreSQL crate. Run format, check, test, and Clippy across the workspace.

## Consequences

Existing `wdrr_scheduler` imports continue to compile. A direct core-only
consumer can avoid database dependencies by importing
`wdrr_scheduler_core`. The facade still includes the PostgreSQL adapter to
preserve its existing API. This change moves ownership and dependencies; it
does not implement new scheduling, rate, lease, or lifecycle behavior. Future
runtime or transport crates should be added only when their deployment or
dependency boundary becomes concrete.

See the [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[workspace guide](../.github/agent-guides/workspace.md).
