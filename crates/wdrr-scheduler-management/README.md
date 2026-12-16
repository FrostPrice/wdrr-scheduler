# WDRR Scheduler management adapter

This optional crate exposes application-authorized scheduler reads and
audited controls through explicit router constructors. It depends on
core ports, Axum/Serde, and Utoipa documentation generation. Production
dependencies do not include PostgreSQL or the worker runtime.

Applications implement `ManagementAuthorizer` to validate a Bearer credential,
grant the exact partition/user/operation, and return an authenticated `ActorId`.
The router requires this authorizer; read permissions do not imply write access.
Audit actors come from authorization. JSON bodies cannot override actor or scope.

Use `partition_inspection_router` with a `ManagementInspection` adapter for health,
bounded active queues, and queue dispatch snapshots. Use
`partition_management_router` with `ManagementControls` to also expose pause,
drain, queue hold/weight, provider spacing/concurrency, and unstarted capacity.
The existing PostgreSQL inspection adapter implements all three read ports;
control adapters are supplied separately. Opt into scoped job and delivery
history with `partition_inspection_router_with_jobs` or
`partition_management_router_with_jobs` and a `ScopedJobInspectionRepository`.
The routes are `/queues/{effective_user}/jobs/{job_id}` and its `/deliveries`
child, under the same partition prefix. Delivery pages accept `limit` (1–100)
and an exclusive positive decimal `after_transition_version`; missing/wrong-scope
jobs return 404, while known empty history returns 200. Existing constructors
retain their partition-only routes.

`ManagementTarget` now includes `job_id: Option<JobId>` for exact job authorization;
partition operations use `None`. This pre-release struct addition requires
existing literal constructors to add `job_id: None`. Job reads and history have
separate permissions; inspection grants no mutation authority. See the explicit composition in
[`tests/support/mod.rs`](tests/support/mod.rs).

Opt into retry readiness overrides with
`partition_management_router_with_job_controls` and `JobManagementRepositories`
containing scoped inspection and scoped retry-wake adapters. It adds POST
`/queues/{effective_user}/jobs/{job_id}/retry-wake` with a distinct `WakeRetry`
permission on the exact job target. Inspect the job, then submit its positive
lifecycle version as `expected_transition_version` (a canonical decimal string)
and a `reason`. The authenticated actor is audited; body actor/target overrides
are rejected. Scope is checked again under PostgreSQL writer locks. Successful
responses distinguish `woken` and `already_ready`; stale cycles and policy
refusals return sanitized 409 codes. Existing constructors do not enable this
mutation. Wake preserves FIFO, held/paused gates, leases, rates, counters, and
outbox, and never authorizes provider execution or terminal replay. See
[decision 0073](../../docs/decisions/management.md#decision-0073).

Serve or merge the returned Axum `Router` in the application. Configure TLS,
request timeouts, connection/pool limits, and real authorization policy there.
Typed transport DTOs and shared Utoipa/Axum registrations supply the OpenAPI 3.1
contract. `openapi()` generates the full contract and `OPENAPI` exports its
committed snapshot. Use `openapi_for(profile)` to document only enabled routes:

| Router constructor | `ManagementApiProfile` | Operations |
| --- | --- | --- |
| `partition_inspection_router` | `PartitionInspection` | 3 |
| `partition_management_router` | `PartitionManagement` | 12 |
| `partition_inspection_router_with_jobs` | `PartitionInspectionWithJobs` | 5 |
| `partition_management_router_with_jobs` | `PartitionManagementWithJobs` | 14 |
| `partition_management_router_with_job_controls` | `PartitionManagementWithJobControls` | 15 |
| `partition_management_router_with_job_lifecycle` | `PartitionManagementWithJobLifecycle` | 17 |
| `outbox_inspection_router` | `OutboxInspection` | 2 |
| `partition_reconciliation_router` | `PartitionReconciliation` | 2 |
| `partition_reconciliation_router_with_repairs` | `PartitionReconciliationWithRepairs` | 4 |
| `capacity_reconciliation_router` | `CapacityReconciliation` | 1 |
| `capacity_reconciliation_router_with_repairs` | `CapacityReconciliationWithRepairs` | 2 |
| `partition_eligibility_router` | `PartitionEligibility` | 1 |
| `operational_metrics_router` | `OperationalMetrics` | 1 |
| `user_rate_inspection_router` | `UserRateInspection` | 3 |
| `user_rate_management_router` | `UserRateManagement` | 6 |

Applications choose how to serve these documents and may configure their servers.
Regenerate and verify the OpenAPI snapshot from Rust:

```sh
cargo run -p wdrr-scheduler-management --example export_openapi -- --write
cargo run -p wdrr-scheduler-management --example export_openapi -- --check
```

Edit the Rust DTOs and endpoint registrations for contract changes. The CI
workspace test step checks the generated snapshot, profile parity, authorization,
and PostgreSQL-backed HTTP workflows.

```sh
cargo test -p wdrr-scheduler-management --all-targets
cargo test -p wdrr-scheduler-management --all-targets -- --include-ignored --test-threads=4
```

The ignored tests use disposable PostgreSQL containers by default. For a test
with a single fixture, `WDRR_TEST_DATABASE_URL` can point at a fresh dedicated
database. Use Docker for tests that create multiple fixtures. The
`management_postgres` suite covers alias search,
editing, clearing, authenticated audits, and repeat requests.

The synthetic [smoke server](examples/smoke_server.rs) provides a loopback
endpoint for [the operator console](../../examples/operator-console/README.md).
It uses development dependencies and test credentials and closes when stdin
closes. Production applications own hosting and credential verification.

## Scoped cancellation and expiry

`partition_management_router_with_job_lifecycle` explicitly adds `POST` commands
at `/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/cancel`
and `/expire`. Supply the existing `JobManagementRepositories` plus
`JobLifecycleControls`, containing scoped repositories, separate application-owned
cancellation/expiry events, and validated outbox limits. The corresponding
`ManagementApiProfile::PartitionManagementWithJobLifecycle` includes both
commands.

Both commands accept only `{"reason":"operator-request"}`. Applications grant
`CancelJob` and `ExpireJob` independently for the exact partition/user/job.
Authenticated actor identity comes from the authorizer. These current-job
commands have no lifecycle-version precondition; retry wake still requires one.
Event encoding is configured by the application and cannot be supplied by clients.

Cancellation returns `cancelled` or `already_cancelled` with a stable delivery ID
and decimal-string version, or `requested`/`already_requested` with both fields
null for a started lease. Requested cancellation preserves reservations and does
not establish that an external call stopped. Confirmed success may still win.
Expiry returns `expired`/`already_expired` only for due unleased work; it refuses
all leased jobs, including expired leases, which require lease-safe recovery.
Not-due/leased/competing-terminal states return 409. Missing and wrong-scope jobs
return 404 without lifecycle metadata. Repeats add no audit or terminal event.
See [decision 0075](../../docs/decisions/management.md#decision-0075).

## Global outbox diagnostics

`outbox_inspection_router` is a separate opt-in router with only
`GET /v1/outbox/unpublished` and `GET /v1/outbox/health`. Supply an
`OutboxAuthorizer` and an `OutboxInspection` adapter (the existing PostgreSQL
inspection repository implements both read ports). `OutboxOperation` grants
`ListUnpublished` and `InspectHealth` independently across the entire scheduler
database. Partition/job authorization never grants these global reads.

The standalone router has JSON fallbacks. When merging it with a partition
router, retain one fallback, for example:

```rust,ignore
let app = partition_router.merge(
    outbox_inspection_router(global_authorizer, outbox_inspection).reset_fallback(),
);
```

`openapi_for(ManagementApiProfile::OutboxInspection)` documents these two routes.
Applications can merge selected profile documents to match their router
composition. The [full contract snapshot](openapi.json) covers every profile.

Backlog queries allow `limit` (default 50, maximum 100) and the paired
`after_created_at`/`after_delivery_id` cursor. Use both fields from `next_after`,
URL-encoding them without rounding. Timestamps accept RFC 3339 offsets and
microseconds, including pre-epoch times; output is UTC. Partial cursor pairs,
sub-microsecond timestamps, leap seconds, duplicates, unknown fields, and invalid
limits return 400 after authorization. Full pages return a continuation hint;
its next page may be empty. Short/empty pages return `next_after: null`.
Publication and insertion can change membership between statement snapshots.

Health accepts `limit` (default 100, maximum 1000). Responses expose
`sample_limit`, `sampled_count`, `complete`, database observation time, nullable
oldest creation time, and four counts that sum to `sampled_count`. Live
claims count as `claimed` even at the last generation. Other exhausted rows
count as `generation_exhausted`. Reusable rows count as `ready_to_claim` when
their claim expiry or, if absent, creation time is due. Future unclaimed
rows count as `not_yet_eligible`. An incomplete sample covers only the oldest
prefix, so zero ready rows cannot establish publisher idleness. Reads return
body-free metadata, never claim generations or mutation tokens, and never
authorize publication. See [decision 0076](../../docs/decisions/management.md#decision-0076)
and [decision 0117](../../docs/decisions/operations.md#decision-0117).

## Scoped reconciliation and repair

`partition_reconciliation_router` exposes only bounded queue and partition
consistency checks. Supply a `ManagementAuthorizer` and `ManagementReconciliation`
(the PostgreSQL reconciliation adapter implements both read ports). The explicit
`partition_reconciliation_router_with_repairs` constructor also takes
`ReconciliationRepairs` containing queue and partition counter repair adapters.
Earlier constructors retain their capabilities. Compose with an existing router
by calling `.merge(reconciliation.reset_fallback())` to retain one JSON fallback.

Each operation requires its own exact-scope permission:

| Method and suffix under `/v1/partitions/{namespace}/{tenant}/{provider}` | Permission |
| --- | --- |
| `GET /reconciliation` | `CheckPartitionConsistency` |
| `GET /queues/{effective_user}/reconciliation` | `CheckQueueConsistency` |
| `POST /repair-counters` | `RepairPartitionCounters` |
| `POST /queues/{effective_user}/repair` | `RepairQueue` |

Checks accept only `limit`, defaulting to 100 with bounds 1–1000. Responses expose
stored counters/head, observed values, completeness, exact-match flags, and
`is_consistent`. Stored wide counters and sequences are decimal strings; observed
counts are bounded integers. Incomplete observations include the extra row used to
detect exhaustion (at most limit plus one), so they are not exact totals. Exact
counter matches are null when incomplete and consistency is not certified.
Checks are observations and do not authorize a later repair or execution.

Repairs accept only `{"limit":100,"reason":"operator-request"}`. Both fields are
required; authenticated actor and scope come from authorization. Never submit
correction values or a prior report. Repositories recount authoritative jobs under
normal writer locks and audit actual previous/corrected values in the same
transaction. A successful change returns `repaired`; matching state returns
`already_correct` with null previous/corrected values and no extra audit.
Incomplete verification or observed counts exceeding policy return 409
`incomplete`/`exceeds_limits`. Missing/wrong scope returns 404.

Queue repair corrects head/count together and preserves earned credit when the
head is unchanged. Partition repair changes only its own counters. Neither repairs
global capacity, changes policy, alters jobs/leases/rates, or writes outbox events.
See
[decision 0077](../../docs/decisions/management.md#decision-0077).

Global capacity checks and repair are separate opt-in capabilities under
[0078](../../docs/decisions/management.md#decision-0078).
`capacity_reconciliation_router` requires `CapacityAuthorizer` and
`GlobalCapacityReconciliationRepository`; `_with_repairs` additionally requires
`GlobalCapacityRepairRepository`. `CheckGlobalCapacity` and `RepairGlobalCapacity`
are independent permissions for the entire database, separate from partition and
outbox grants. The matching profiles are `CapacityReconciliation` and
`CapacityReconciliationWithRepairs`.

`GET /v1/capacity/reconciliation?limit=100` reports bounded active-job counts;
incomplete samples include a lookahead and return null exact matches.
`POST /v1/capacity/repair` accepts only `{"limit":100,"reason":"operator-request"}`.
It recounts under the singleton writer lock and audits authenticated actors and
actual changes. Repeats are no-ops; incomplete/over-policy counts return 409.
This administrative lock can delay admissions and terminal transitions across
partitions. Queue/partition counters and policies remain unchanged.

`partition_eligibility_router` adds only
`GET /v1/partitions/{namespace}/{tenant}/{provider}/eligibility?limit=100` under
independent exact-partition `InspectEligibility` authorization. Supply a
`PartitionEligibilityInspectionRepository`; earlier constructors gain no ports
or routes. `PartitionEligibility` is its matching OpenAPI profile.
The 1–1000 budget bounds classified queues in one snapshot. Lookahead detects
incompleteness but is not counted; simultaneous blocker counts may overlap.
`oldest_eligible_ready_at`/`oldest_eligible_ready_age_us` describe sampled eligible
heads and time since persisted readiness, not continuously eligible duration.
Incomplete counts and oldest readiness are not partition totals/minima.
See [operator runbooks](../../docs/operations/README.md) for diagnosis/recovery.

## Operational metrics

`operational_metrics_router` installs only `GET /metrics` with an independent
global `MetricsAuthorizer`. It covers the configured partitions and global outbox;
other management/outbox/capacity credentials do not imply access. Set fixed
sample budgets and at most sixteen unique deployment aliases with
`MetricsSettings::new`. Aliases are 1–32 ASCII letters/digits/underscores, start
with a letter, and must never encode user/job identities. Existing constructors
retain their routes/ports. `OperationalMetrics` is the matching OpenAPI profile.

```rust,ignore
let counters = Arc::new(RecoveryMetrics::default());
let settings = MetricsSettings::new(
    vec![MetricsPartition { label: "provider_a".into(), partition }],
    EligibilityLimit::new(100)?,
    OutboxHealthLimit::new(100)?,
)?;
let router = operational_metrics_router(
    metrics_authorizer, inspection, settings, counters.clone(),
);
// Pass counters.as_ref() to RecoveryRunner::run_observed/recover_once_observed.
```

The exporter uses Prometheus text 0.0.4 for success and sanitized JSON for errors.
It collects stored capacity/lease gauges, bounded eligibility and outbox samples
with completeness/observation times, and local recovery counters. Samples remain
samples; missing oldest-age series are omitted. Scrapes are all-or-error and
have separate database observation timestamps. Saturating process-local counters
track returned results, may omit unreturned partial commits, and reset on restart.
They do not establish exact durable totals or runtime liveness. Numeric metrics
can round wide counters; JSON and locked repair remain the exact interfaces.
See the [metrics/drill runbook](../../docs/operations/metrics-and-drills.md).

The runnable `smoke_server` example composes all current routers with disposable
PostgreSQL and synthetic credentials for local verification. It is not a bundled
production identity policy or deployment service. The production management
crate still has no PostgreSQL/runtime dependency; recovery drill tests use a
runtime dev-dependency to verify the application composition.
