# WDRR Scheduler

This repository provides a reusable, durable scheduler for provider work. It uses
**weighted deficit round robin (WDRR)** over per-user FIFO queues, so an
application can control both a user's maximum throughput and its relative
priority under contention.

The [main library implementation and local functional verification](docs/0110-library-completion-audit.md)
are complete within the [library delivery scope](docs/0109-library-delivery-scope.md).
Load/performance validation remains deferred under [0094](docs/0094-main-implementation-before-load-validation.md);
applications own hosting, provider integration and production acceptance.

The workspace has typed core contracts, a versioned PostgreSQL schema,
idempotent admission, fenced WDRR preparation and claims, attempt start,
durable lifecycle transitions, and outbox publication. A runtime crate polls
the outbox and calls an application publisher. It can execute one already
claimed job through attempt start, handler timeout, and fenced outcome
transitions. A sequential partition runner connects coordinator lease, ring
preparation, claim, and worker execution. A recovery runner polls the durable
lease and expiry adapters, including terminal recovery when a retry delay no
longer fits before the business deadline. An optional management crate exposes
partition inspection and audited controls through application-authorized HTTP.
Opt-in job and delivery-history routes enforce the authorized partition/user/job
scope in PostgreSQL, with bounded version-based delivery pages.
An opt-in audited retry-wake HTTP command uses the inspected lifecycle version
and rechecks scope under writer locks while preserving execution gates.
Separate opt-in cancellation and expiry commands enforce the same authoritative
scope boundary and use application-owned terminal events.
A separately authorized outbox router exposes bounded global backlog pages and
health samples with explicit completeness.
An independent global metrics router exports fixed-label Prometheus observations
for capacity, leases, sampled eligibility/outbox state, and local recovery results.
The recovery runner has additive observed entry points; telemetry grants no
scheduling authority and does not establish exact durable transition totals.
The runtime's optional `tracing` feature adds fixed-name async operation spans
without application identities, payloads or error bodies. Applications supply
subscribers and exporters; see the [observability runbook](docs/operations/metrics-and-drills.md).
An explicit bounded audit reporter composes an application-owned reporting store
with durable capture, historical backfill and fenced receipts. The
[application reference](examples/audit-reporting/README.md) demonstrates separate
PostgreSQL acceptance, immutable replay, role grants and bounded signal shutdown.
Opt-in scoped reconciliation and audited queue/partition repair routes verify
current jobs under normal writer locks before correcting stored state.
The partition runner declines a returned unstarted claim when it observes
shutdown before worker execution.
An audited queue-hold command can pause and resume one user FIFO without
changing its jobs or pending quota.
Read-only reconciliation checks compare stored queue, partition, and global
capacity counters with bounded active-job samples. Audited repair commands
can correct one partition's counters or global pending capacity after an
exact bounded recount under normal writer locks. An atomic queue repair
corrects one user FIFO head and pending count together, including empty queues.
Cancellation now terminalizes an unstarted leased job immediately, releasing
its reservation and advancing its FIFO in the outbox transaction.
A started worker can acknowledge a cancellation after a non-success handler
result; a confirmed success is recorded as success.

Applications can expire a due unleased job by ID or run a bounded expiry pass
within one partition, with actor/reason audit and atomic FIFO, quota, and outbox
updates.

Audited controls can pause/resume a partition and change one queue weight
within current limits. Pausing retains existing leases; weight changes preserve
earned WDRR credit.

Read-only diagnostics expose job lifecycle and lease metadata, plus bounded
delivery history for one job. Payload bodies and mutation tokens are omitted.

Outbox diagnostics also offer global unpublished pages and a bounded health
sample with explicit completeness and ready/claimed/exhausted counts.

Queue dispatch snapshots explain combined holds, head timing, rate, capacity,
and policy blockers without granting credit or authorizing a claim. Due retry
heads resume through the normal fenced claim path after their delay.

Provider start spacing can be changed through an audited, versioned control
that retains committed rate slots and the last-start bound. Stored policy is
inspectable without changing concurrency or user-rate limits.

The core also has pure, queue-local
[WDRR credit decisions](docs/0020-pure-wdrr-decision-engine.md) and a
deterministic ring reference test. They do not serve as an in-memory source of
authority; PostgreSQL persists ring visits, claim debit, and leases.

A PostgreSQL integration-test fixture exercises durable scheduling paths.
Capacity and partition policy rows must be explicitly provisioned before
admission. See the [ordered documentation index](docs/README.md) for the
implemented library capabilities and deferred validation milestones.

Audited partition drain/resume stops new admission while accepted work continues.
Versioned provider concurrency updates preserve existing leases when lowering
the ceiling; new claims wait for capacity. An audited unstarted-cap setter
supports changes within current concurrency and reservation counts. Claims
honor the smaller of caller and durable caps after reconfiguration.
See [operational controls](docs/0067-partition-operational-controls.md) and
[unstarted capacity](docs/0068-unstarted-capacity-control.md).

Read-only [partition diagnostics](docs/0069-partition-operational-diagnostics.md)
combine stored health and coordinator observations with bounded active-queue
pages, including held queues. Observations do not authorize execution or prove
that a drain has completed.

An application-authorized [retry wake](docs/0070-audited-retry-wake.md) can
shorten one scheduled retry delay with atomic audit and an observed-version
check. It preserves FIFO and execution gates and cannot revive terminal jobs.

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

See the [workspace decision](docs/0023-cargo-workspace-boundaries.md) for the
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

## Core model

Each fairness partition has an active ring of user queues:

```text
application/tenant + provider
├── user A: [a1, a2, a3]  weight=1, deficit=...
├── user B: [b1, b2]      weight=2, deficit=...
└── user C: [c1]          weight=1, deficit=...
```

The provider partition is the shared dispatch lane and control point; it is
not an additional durable FIFO after WDRR selection. The scheduler chooses
directly among eligible user FIFO heads.

On each provider opportunity, the scheduler visits an eligible queue, adds its
configured quantum once per visit to its persisted deficit, and leases its FIFO
head when that job's cost fits. A claim reserves provider in-flight capacity;
fenced attempt start authorizes provider and user rate slots. A queue may
retain the cursor while it has spendable deficit and is eligible; otherwise
the cursor advances. A user that is rate-limited, retry-waiting, paused, or
empty does not block another eligible user.

Weights express relative service share; user rate limits express an absolute
ceiling. A higher weight never bypasses a user or provider rate limit.
Each provider separately configures a start-rate ceiling and a maximum number
of concurrent leased attempts. Claim reserves concurrency; a fenced worker
attempt start authorizes the provider and scoped-user rate slots. Starting a
call does not release its concurrency permit; completion or safe lease recovery
does. The core crate validates the two provider values but does not enforce
them. The accepted [bounded handoff policy](docs/0017-unstarted-lease-handoff-proposal.md)
caps short-lived unstarted claims and releases an unstarted claim if its start
authorization can no longer proceed. Operational values are still to be set
and the handoff is implemented by fenced claim, attempt start, decline, and
expiry recovery. The
[handoff limits value](docs/0018-handoff-limits-value-contract.md) validates
structural capacity and lease-budget relationships.

The user start-rate value is validated independently of its configured
cross-provider scope; attempt start commits the shared rate slot.

Under enough eligible demand and provider capacity, the scheduler aims to fill
smooth provider start slots; one blocked user's queue does not stop other
eligible users. This concerns call starts, not constant completion throughput.

## Architecture

PostgreSQL is the authoritative scheduler control plane:

- jobs, FIFO heads, WDRR cursor and deficits;
- admission idempotency, quotas, rate slots, retries, and terminal state;
- fenced leases and provider concurrency;
- transactional outbox records and administrative audit history.

The scheduler exposes a transport-neutral transactional outbox for lifecycle
and integration events. Delivery is supplied by an application-specific
publisher; it is not part of scheduler correctness. Redis is not required for
correctness and must not own fairness, rate, or lease state.

For production, use a PostgreSQL instance or cluster dedicated to scheduler
state. This avoids contention with application write models and read-model
projections while retaining normal PostgreSQL backup, inspection, and repair
tools.

## Multiple replicas

Every scheduler replica has a unique instance ID. Replicas compete for a
short-lived, database-backed lease per fairness partition; one is active at a
time, while the others stand by. The active replica makes the small serialized
WDRR claim decision and creates a fenced job lease. Any worker replica may then
execute the provider call. Lease fencing rejects late writes from a failed or
superseded replica.

This separates a low-rate serialized control plane from a horizontally scalable
provider-worker data plane. Kubernetes leader election may reduce contention,
but PostgreSQL leases and fencing remain the correctness authority.

## Scaling contract

`strict` mode gives exact WDRR for committed claim decisions and a smooth
provider-wide ceiling on attempt-start authorizations within one fairness
partition. A stalled or declined handoff may reorder actual call starts, and
worker delay can separate authorization from the network call. Scheduling
decisions are necessarily serialized; provider calls may still run in
parallel.

For a proven high-rate hotspot, `partitioned` mode can map queues to stable
shards and allocate provider capacity between them. It preserves exact WDRR
inside each shard but offers a bounded, documented approximation across shards.
The scheduler must never silently change this guarantee.

See the [operator runbooks](docs/operations/README.md) for supported diagnosis,
bounded repair, lease recovery, delivery backlog, restore, and shutdown workflows.

See the [ordered documentation index](docs/README.md) for the active design,
architecture decisions, implementation plan, and history.

Contributors and coding agents should start with [AGENTS.md](AGENTS.md) for
task routing and the repository's working guides.


Opt-in [payload retention](docs/operations/retention.md) now scrubs eligible
terminal job payloads and published event bodies in bounded audited passes, with
separate application-configured windows and a stoppable runtime. Identity,
lifecycle/delivery metadata and audit remain indefinitely; no default TTL or
physical row deletion is supplied. Admission retries use SHA-256 content comparison
after payload scrubbing. Upgrade admission readers before enabling maintenance.


[Durable dispatch validation](crates/wdrr-scheduler-runtime/benchmarks/README.md)
now compares PostgreSQL weighted claims, FIFO and credit with an independent
finite-ring oracle and exercises integrated blockers, fencing, capacity and
shared start rates. Synthetic timing captures document their measurement limits;
representative workload and production SLO acceptance remain open.


Optional runtime histograms and the application-owned stdout/OTLP exporter example
are documented in the [telemetry reference](examples/telemetry/README.md). Its
Collector/Prometheus/Grafana stack and two dashboards are validated with finite
synthetic observations; applications still own authentication, hosting, resources,
exporter policy and deployment acceptance.
