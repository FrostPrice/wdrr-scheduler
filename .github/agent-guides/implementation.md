# Implementation guide

## Repository layout

The workspace separates core contracts, PostgreSQL durability, Tokio runtime,
optional management HTTP and optional cache projections. See the
[root overview](../../README.md#workspace) for package responsibilities and the
[implementation inventory](../../docs/implementation-status.md) for source/test evidence.
Read the [active design](../../docs/0002-wdrr-scheduler-design.md) before behavior changes.

The core exposes model, policy and ports through its public root. PostgreSQL owns
migrations and durable adapters; runtime composes those adapters with application
handlers. Management owns Axum/Utoipa DTOs and authorization boundaries. Cache
owns serialization, L1/Redis and advisory projections. No cache grants execution authority.

Keep one contract area per internal module and preserve public root reexports
when extracting modules. Prefer cohesive helpers over generic abstractions that
hide transaction boundaries or lock order. Integration tests live in each
crate's `tests/`; fixtures remain application-independent.

### Module organization

Group related operations in a private domain directory with a `mod.rs` entry
point. Inside `queue/`, use `hold.rs`, `weight.rs` and `repair.rs` rather than
repeating the directory name in each filename. Keep each transaction or port
in its own focused file; a domain module is navigation and ownership, not a
new catch-all implementation. Reexport consumer-facing types through the same
crate root. Intermediate public reexports inside private modules do not make
those module paths public.

| Crate | Internal groups |
| --- | --- |
| Core ports | `queue/`, `partition/`, `dispatch/`, `lifecycle/`, `recovery/`, `outbox/` |
| PostgreSQL | Matching operation groups; `inspection/` retains its shared read decoders and SQL |
| Runtime | `partition/` owns dispatch, runner, pool and wake hints; `worker/` owns execution and retry decisions |
| Management | `jobs/` owns scoped inspection, lifecycle, retry wake and wire conversion; `dto/` and `metrics/` retain their existing groups |
| Cache | Existing compact top-level responsibilities and `codec/` remain sufficient |

Keep cross-domain concerns such as reconciliation, transaction retry, shared
policy-control results and shared user rates outside a misleading single-domain
group. Do not add directories for isolated files just to mirror another crate.
When moving code, inspect embedded SQL paths, feature gates, generated route
registration and tracing metadata. Runtime span targets are explicit where
module moves would otherwise change them; preserve the fixed targets consumed
by telemetry. Test names remain stable even when implementation paths change.

Decision history is collected by topic under `docs/decisions/`. Keep milestone
outcomes in the concise roadmap and detailed source/test evidence in the inventory;
do not append repeated capability progress paragraphs to entry-point documents.

## Public boundaries

Keep each internal module centered on one contract area. Core's `src/lib.rs`
reexports model, policy, and ports; the PostgreSQL crate reexports its durable
adapters. Do not expose private module paths or persistence types merely to
make one implementation convenient. When a public type or port changes,
exercise it from core's `tests/` through `wdrr_scheduler_core` imports, as an
application adapter would. Keep SQLx and migrations in the PostgreSQL member
and follow the [workspace guide](workspace.md) before adding members.

Keep the scheduler core independent of application domain types and any
particular message transport. Model a provider, namespace, tenant, effective
user, job, cost, and deadline as explicit values. Resolve an application's
identity hierarchy at its adapter boundary before admission; persist the
resolved effective user for fairness and rate accounting.

Keep canonical identity separate from display metadata. Preserve canonical IDs
in authorization, scheduling, continuation cursors, and metric labels. See
[display aliases](../../docs/decisions/postgres.md#decision-0112) for storage and
inspection details.

Keep provider execution behind a handler interface and outbox delivery behind a
publisher interface. Use versioned payloads or durable payload references with a
declared size limit. Keep provider names, business events, and transport formats
behind application interfaces.

## Change discipline

- Define the capability scope, acceptance checks, invariants, and failure cases.
  Keep each commit buildable and follow the [branching guide](branching.md).
  Strict-mode changes should preserve the strict scheduling contract.
- Validate configuration and document its scope and bounds, including explicit
  retention windows and batch limits. Keep pure value validation separate from
  authorization and enforcement.
- Keep partition, queue, job, and outbox state inspectable through stable IDs
  and structured outcomes. Separate read-only inspection from audited mutations.
  Use supported lifecycle transitions for active work.
- Keep examples synthetic. Update the active design when behavior changes and
  the relevant guide when a repository convention changes. Record verification
  evidence in the [inventory](../../docs/implementation-status.md) and use the
  [verification guide](verification.md) to select checks.

## PostgreSQL and runtime

- Keep transaction boundaries and lock order visible. Use authoritative queue
  state under the current coordinator fence for WDRR transitions. Keep the
  prestart claim separate from the handler's started attempt, which follows
  committed rate slots and a durable attempt marker. Keep external calls, Redis
  access, and event publication outside PostgreSQL transactions.
- Follow the [migration guide](migrations.md) and
  [schema decision](../../docs/decisions/postgres.md#decision-0021) for replay,
  compatibility, and verification. Use the [correctness guide](correctness.md)
  for dispatch, leases, lock order, and lifecycle changes.
- Keep PostgreSQL transaction-abort retries distinct from provider retries and
  runtime polling. Preserve original request identity, exact scope and audit
  actor. Revalidate current state and database time after each abort. Preserve
  the SQLSTATE until classification and keep retries inside the documented
  writer boundary. Update the [retry coverage audit](../../docs/decisions/retries.md#decision-0101)
  when adding a writer or changing its boundary.
- Preserve handler, lease, and handoff budget arithmetic. Provider-client
  timeouts, error classification, and idempotency belong to the application
  handler. See [handler timing](../../docs/decisions/lifecycle.md#decision-0081)
  and [retry backoff](../../docs/decisions/lifecycle.md#decision-0089).

## HTTP, cache, and observability

- Authorize the exact operation and target before parsing operation input or
  accessing storage. Preserve authenticated audit identity, bounded input and
  pagination, sanitized errors, profile isolation, and generated route parity.
  Keep OpenAPI metadata with the Rust registrations and DTOs. See the
  [HTTP decisions](../../docs/decisions/management.md) and
  [operational controls](../../docs/decisions/operations.md).
- Keep cache and wake advice read-only, bounded, and explicitly composed.
  Preserve provenance, source errors, expiry bounds, fallback, and the existing
  monotonic polling cap. Keep network reads outside dispatch locks and PostgreSQL
  authoritative for scheduling decisions. See [wake advice](../../docs/decisions/runtime.md#decision-0103),
  [cache projections](../../docs/decisions/runtime.md#decision-0104), and
  [monotonic clock boundary](../../docs/decisions/runtime.md#decision-0105).
- Keep tracing names and targets stable. Use scoped application-owned
  subscribers and exporters, avoid capturing sensitive arguments or errors,
  and keep entered-span guards out of await points. SDK and exporter wiring
  belongs in examples or applications. See [tracing](../../docs/decisions/runtime.md#decision-0088)
  and [telemetry](../../docs/decisions/runtime.md#decision-0106).
- Retention preserves identity, lifecycle, and audit history. Audit reporting
  preserves immutable sink replay and calls the sink outside source writer locks.
  See [retention](../../docs/decisions/lifecycle.md#decision-0084) and
  [audit reporting](../../docs/decisions/runtime.md#decision-0107) for the
  detailed transaction and record contracts.
