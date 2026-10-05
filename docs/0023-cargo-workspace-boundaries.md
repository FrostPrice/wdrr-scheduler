# 0023 — Cargo workspace boundaries

Status: Accepted initial split; expanded by 0043. Superseded by: none.

## Context

The single-package repository mixed transport-neutral contracts, pure WDRR
policy, PostgreSQL migrations and queries, and database integration tests.
Its production dependency graph included SQLx and Chrono even for users of
core contracts. Rearranging modules inside that package would improve file
navigation but would not isolate database dependencies or test ownership.
No application currently consumes the package, so there is no public import
path to preserve. The [workspace guide](../.github/agent-guides/workspace.md)
identifies this dependency boundary as a reason to split.

## Decision

- Use a virtual Cargo workspace root with two members under `crates/` and one
  root lockfile. `crates/` groups package roots; each member's Rust source
  stays in its own `src/` directory.
  [Cargo's workspace reference](https://doc.rust-lang.org/cargo/reference/workspaces.html)
  permits member paths such as `crates/*` and does not prescribe a directory
  name for members.
- `wdrr-scheduler-core` owns generic model, policy, and ports, organized under
  `model/`, `policy/`, and `ports/`. It has no SQLx, Chrono, PostgreSQL, Redis,
  HTTP, or application-domain dependency. Its integration tests exercise the
  core's public API and the small WDRR reference model.
- `wdrr-scheduler-postgres` owns migrations, SQLx admission and inspection
  adapters, database fixtures, and database integration tests. It depends on
  core; core does not depend on it. There is no root facade package. Consumers
  import contracts from `wdrr_scheduler_core` and PostgreSQL adapters from
  `wdrr_scheduler_postgres`.
- Run format, check, test, and Clippy across the workspace. Keep migrations
  relative to the PostgreSQL member's manifest and one `Cargo.lock` at the
  workspace root.

## Consequences

Core-only consumers do not resolve database dependencies. The database crate
owns its SQL and integration-test cycle. The split changes import paths and
package names without adding scheduling, rate, lease, or lifecycle behavior.
A runtime crate was added when the continuous outbox loop introduced Tokio
timing and shutdown orchestration; see [0043](0043-outbox-runner.md).

See the [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[workspace guide](../.github/agent-guides/workspace.md).
