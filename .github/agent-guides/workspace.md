# Cargo workspace evolution guide

Read the [implementation guide](implementation.md),
[active design](../../docs/0002-wdrr-scheduler-design.md), and
[decision 0023](../../docs/decisions/delivery.md#decision-0023) and
[decision 0043](../../docs/decisions/runtime.md#decision-0043) first. The workspace now has
core, PostgreSQL, runtime, management, and optional cache crates under a virtual
root. Keep new responsibilities within these boundaries until a concrete dependency or
deployment reason justifies another member.

## When to consider a split

Propose another workspace member when a real boundary has emerged, such as:

- Worker/runtime dependencies or deployment artifacts create a distinct
  build and test cycle from the core.
- An optional adapter can be consumed without forcing its transport or
  framework dependencies on every application.
- The existing crate's dependency graph or ownership is becoming harder to
  maintain, and a proposed split measurably improves it.

Module count, source-file length, or a hypothetical future integration alone
is not a reason for another crate. State the concrete problem and compare a
new member with a simpler module boundary before restructuring.

## Boundary rules

The core, PostgreSQL, runtime, management, and cache dependency boundaries are
implemented. Other optional adapters remain possible future members, not prescribed layout:

| Boundary | Owns | Must not own |
| --- | --- | --- |
| `wdrr-scheduler-core` | Generic IDs, configuration, WDRR rules, domain contracts, and ports | PostgreSQL, Redis, HTTP, or application-specific dependencies |
| `wdrr-scheduler-postgres` | Migrations and authoritative repository transactions | Provider calls, domain-specific payload logic, or Redis correctness |
| `wdrr-scheduler-runtime` | Bounded dispatch, worker, recovery, publisher and maintenance orchestration | A second source of truth for rate, leases, or fairness |
| `wdrr-scheduler-management` | HTTP/JSON contracts and application-supplied authorization | Durable scheduling decisions, provider calls, or built-in identity policy |
| `wdrr-scheduler-cache` | Non-authoritative typed projections and source composition; L1/Redis storage follows 0104 | Claims, WDRR/rate/lease authority, implicit authenticated HTTP reads |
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
2. Keep public API changes explicit. Core contracts are exported by
   `wdrr-scheduler-core`, database adapters by `wdrr-scheduler-postgres`,
   orchestration by `wdrr-scheduler-runtime`, and HTTP translation by
   `wdrr-scheduler-management`.
3. Move one coherent boundary at a time. Keep one root lockfile, shared
   toolchain conventions, and workspace-wide format, check, test, and Clippy
   coverage. Ensure every commit builds and tests continue to exercise the
   public crate APIs as an application would.
4. Update `AGENTS.md`, the relevant guides, active design, milestone plan,
   CI commands, and examples to match the actual layout. Record a numbered
   decision if the split changes product or public API guarantees. Remove
   stale single-crate claims only after the corresponding migration lands.

The root `Cargo.toml` is a virtual manifest with no root package. Generic
code belongs under
`crates/wdrr-scheduler-core/src/{model,policy,ports}/`; SQLx code, migrations,
and database tests belong under `crates/wdrr-scheduler-postgres/`. Keep
`crates/wdrr-scheduler-core/tests/public_api.rs` and `wdrr_reference.rs`
exercising the core's public API.

Operational metrics do not add a production runtime/management dependency.
Management's recovery_drills tests use runtime as a dev-dependency to compose
real runners with authenticated HTTP observations. Keep that edge test-only;
core remains independent of telemetry frameworks and HTTP/database runtimes.


Decision [0104](../../docs/decisions/runtime.md#decision-0104) adds the optional
cache member without moving existing source or creating reverse dependencies.
Its serialization/hashing and Tokio timer dependencies stay inside this member
alongside core; core itself retains no normal dependencies.
The redis-rs client remains behind the default-disabled `redis` feature. Retain
independent default/feature compile, fixture, doctest and Clippy checks. Applications compose PostgreSQL-backed source ports; neither
runtime nor management silently acquires a cache. Candidate views remain distinct
from `PreparedHead`, and cached policy/read metadata never grants execution.


The optional cache member's real source/runner tests use PostgreSQL, runtime and
SQLx as dev-dependencies only (0104). Keep those integration edges out of normal
library dependencies; no production crate may acquire an implicit cache edge.
Default library compile/dependency checks must exclude Redis, SQLx and runtime.


Runtime's default-disabled 0106 `telemetry` feature adds only OpenTelemetry metrics
API and tracing-subscriber to its normal graph and implies `tracing`. Core and
PostgreSQL do not acquire these dependencies. SDK/exporter support is dev/example
only. Keep independent default, tracing, telemetry and all-feature compile/test/
Clippy gates; do not make application collector wiring a library global.


The runtime exporter application remains a feature-required Cargo example; SDK,
stdout, OTLP/HTTP/TLS and tracing bridge stay under dev-dependencies. The root
`examples/telemetry/` directory contains reference deployment assets, not another
Cargo member or application scheduler host. CI validates that local reference in
its own job. Do not promote its synthetic identities, anonymous local Viewer or
transport/resource budgets to application defaults.
