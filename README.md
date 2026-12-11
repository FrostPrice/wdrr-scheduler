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

1. Admit a job idempotently into its user/provider queue.
2. A fenced coordinator visits eligible FIFO heads and assigns WDRR credit.
3. A claim reserves concurrency; attempt start commits provider and user rate slots.
4. The application handler runs outside database transactions.
5. Completion or safe recovery updates lifecycle, FIFO, counters and outbox together.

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
[integration guide](crates/wdrr-scheduler-management/README.md) and
[local API contract checks](postman/README.md).

See the [workspace decision](docs/decisions/delivery.md#decision-0023) for the
crate graph. Run checks for every package with
`cargo nextest run --workspace --all-targets`. With Docker running, include
the PostgreSQL tests using
`cargo nextest run --workspace --all-targets --run-ignored all --test-threads 4`.
Nextest is available in the devenv shell. If it is unavailable, use
`cargo test --workspace --all-targets` or
`cargo test --workspace --all-targets -- --include-ignored --test-threads=4`.
Run doctests separately with `cargo test --workspace --doc`.

The scheduler is designed for containerized applications with multiple
replicas. All replicas share one durable scheduler state; no pod-local cursor,
rate bucket, deficit, or queue is authoritative.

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
