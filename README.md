# WDRR Scheduler

A Rust library for durable, weighted scheduling of provider work. Each user has
a FIFO queue; weighted deficit round robin (WDRR) shares capacity among eligible
queues. PostgreSQL stores queue order, credit, rate slots, quotas and fenced
leases, so multiple application replicas share the same scheduling state.

The library implementation and functional verification are recorded in the
[completion audit](docs/decisions/delivery.md#decision-0110). Representative load,
performance and storage acceptance remain deferred. Applications supply provider
clients, authentication, hosting, operational settings and production acceptance.

## How it works

A partition is identified by namespace, tenant, and provider. Each effective
user has a FIFO within that partition.

```mermaid
flowchart LR
    Admit["Admit to user FIFO<br/>PostgreSQL"] --> Claim["Fenced WDRR claim<br/>PostgreSQL"]
    Claim --> Start["Commit rate slots and attempt start<br/>PostgreSQL"]
    Start --> Handler["Run application handler<br/>Outside the transaction"]
    Handler --> Outcome["Record outcome<br/>PostgreSQL"]
```

A claim reserves capacity. Attempt start commits provider and user rate slots
before the handler runs. A live retry keeps the job at the FIFO head. A terminal
transition advances the head and updates counters and the outbox together.
See [worker lifecycle and recovery](docs/0002-wdrr-scheduler-design.md#worker-lifecycle-and-failure-recovery)
for the paths after a failure or a lost lease.

Weights control relative share under contention. Rate limits set absolute
ceilings. A blocked user does not stop other eligible users. Lease fencing
rejects stale writes; external provider execution requires application idempotency.
The scheduler cannot promise exactly-once external calls.

## Workspace

| Package | Responsibility |
| --- | --- |
| `wdrr-scheduler-core` | Transport-neutral model, scheduling policy, and ports |
| `wdrr-scheduler-postgres` | Migrations, durable adapters, and database tests |
| `wdrr-scheduler-runtime` | Tokio outbox polling, partition claim and worker execution, and bounded lifecycle recovery |
| `wdrr-scheduler-management` | Application-authorized HTTP adapter with typed DTOs and generated OpenAPI 3.1 |
| [`wdrr-scheduler-cache`](crates/wdrr-scheduler-cache/README.md) | Optional bounded L1 and opt-in Redis read projections, source fallback and refresh |

Consumers import contracts from `wdrr_scheduler_core`, durable adapters from
`wdrr_scheduler_postgres`, orchestration from `wdrr_scheduler_runtime`, and the
optional HTTP adapter from `wdrr_scheduler_management`. See its
[integration guide and API checks](crates/wdrr-scheduler-management/README.md).

See the [workspace decision](docs/decisions/delivery.md#decision-0023) for the
crate graph.

## Verify locally

Run the default-feature tests with `cargo test --workspace --all-targets` or
`cargo nextest run --workspace --all-targets`. Run doctests separately with
`cargo test --workspace --doc`. The [verification guide](.github/agent-guides/verification.md)
covers disposable PostgreSQL fixtures, Redis and telemetry features, and how
to select functional checks while deferring dedicated load runs.

## Supported operations

The libraries provide cancellation, expiry, retries, queue hold/release,
partition pause/drain, versioned rate and capacity controls, bounded inspection,
and audited reconciliation/repair. The optional management adapter exposes
explicitly authorized HTTP constructors and generated OpenAPI.

Optional cache projections accelerate reads and wake hints; PostgreSQL remains
authoritative. Payload retention scrubs eligible terminal payloads and published
bodies while retaining identity and lifecycle history. Runtime tracing, metrics,
and durable audit reporting require explicit application configuration.

## Read next

- [Documentation guide](docs/README.md): design, delivery status and decision history.
- [Operator runbooks](docs/operations/README.md): diagnosis, recovery and maintenance.
- [Local operator console](examples/operator-console/README.md) for monitoring, diagnosis, and audited controls.
- [Telemetry example](examples/telemetry/README.md) and [audit reporting example](examples/audit-reporting/README.md).
- [Contributor guide](AGENTS.md): repository conventions and verification.
