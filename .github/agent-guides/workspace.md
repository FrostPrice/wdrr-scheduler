# Cargo workspace evolution guide

This is guidance for future repository changes, not a decision to split the
current crate. Read the [implementation guide](implementation.md) and
[active design](../../docs/0002-wdrr-scheduler-design.md) first. Today the
repository is one `wdrr-scheduler` crate with typed contracts and a first
PostgreSQL admission adapter. Keep it cohesive while separate crates would
only add packaging and coordination work.

## When to consider a split

Propose a Cargo workspace when a real boundary has emerged, such as:

- PostgreSQL migrations, queries, and integration-test dependencies need to
  evolve independently of transport-neutral scheduling contracts.
- Worker/runtime dependencies or deployment artifacts create a distinct
  build and test cycle from the core.
- An optional adapter can be consumed without forcing its transport or
  framework dependencies on every application.
- The existing crate's dependency graph or ownership is becoming harder to
  maintain, and a proposed split measurably improves it.

Module count, source-file length, or a hypothetical future integration alone
is not a reason to split. State the concrete problem and compare a workspace
with simpler module or feature-boundary changes before restructuring.

## Boundary rules

If a workspace is justified, start with the smallest useful set of crates.
Possible responsibilities—not prescribed names or a required layout—are:

| Boundary | Owns | Must not own |
| --- | --- | --- |
| Core | Generic IDs, configuration, WDRR rules, domain contracts, and ports | PostgreSQL, Redis, HTTP, or application-specific dependencies |
| PostgreSQL | Migrations and authoritative repository transactions | Provider calls, domain-specific payload logic, or Redis correctness |
| Runtime | Coordinator and worker orchestration using core ports | A second source of truth for rate, leases, or fairness |
| Optional adapters | HTTP, cache, or application transport integration | Hidden changes to strict WDRR or durable lifecycle semantics |

Keep dependencies acyclic and directed toward the core. Do not duplicate
domain types or create an adapter merely to make a diagram symmetrical.
Redis remains an optional acceleration layer; splitting crates never makes
it authoritative. A separate worker or API binary can be a workspace member
when it has a real deployment boundary.

## How to make the change

1. Document the motivating dependency, testing, ownership, or deployment
   problem and the proposed crate graph. Identify the public API and any
   application import paths that would change. Get the architecture decision
   reviewed before a broad move.
2. Keep `wdrr-scheduler`'s public facade compatible where practical. If its
   package name or exported paths must change, treat that as an explicit API
   migration, not a file move hidden in a refactor commit.
3. Move one coherent boundary at a time. Keep one root lockfile, shared
   toolchain conventions, and workspace-wide format, check, test, and Clippy
   coverage. Ensure every commit builds and tests continue to exercise the
   public facade as an application would.
4. Update `AGENTS.md`, the relevant guides, active design, milestone plan,
   CI commands, and examples to match the actual layout. Record a numbered
   decision if the split changes product or public API guarantees. Remove
   stale single-crate claims only after the corresponding migration lands.

Do not create the workspace preemptively for the current admission slice.
