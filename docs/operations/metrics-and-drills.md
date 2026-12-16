# Operational metrics and recovery drills

## Configure and scrape

Applications explicitly compose `operational_metrics_router` with their other
management routers, retaining one Axum fallback. Supply:

- `MetricsAuthorizer`: a separate global credential/access policy covering the
  configured partitions, entire database outbox, and shared process-local recovery
  observations, which may span other partitions. Existing partition,
  outbox, and capacity grants imply no metrics access.
- `MetricsSettings`: up to sixteen unique partition keys and unique 1–32 ASCII
  deployment aliases, plus fixed eligibility and outbox sample budgets (1–1000).
  Aliases start with a letter and contain letters/digits/underscores. Use stable
  deployment/provider names, never user/job identities. Targets are configured
  at startup rather than discovered from request parameters or job records.
- The existing PostgreSQL inspection adapter through `MetricsInspection`.
- An `Arc<RecoveryMetrics>` shared with the recovery runner in this process.

The composition is optional and does not add routes to earlier constructors.
The matching OpenAPI profile is `OperationalMetrics`; the full generated API
also documents the text response. See the management integration guide for
Rust composition and the local runnable fixture for a synthetic hosted example.

With the application's metrics credential:

```sh
curl --fail-with-body -H "Authorization: Bearer ${METRICS_TOKEN}" \
  "${MANAGEMENT_URL}/metrics"
```

Successful responses use Prometheus text 0.0.4, HELP/TYPE metadata, seconds for
time values, and no-store. Errors use the existing sanitized JSON envelope.
No query override is accepted. Scrapes read existing diagnostics; they do not
publish, repair, claim, or change scheduling state. Applications own TLS,
credential verification, request/database timeouts, and Prometheus configuration.

## Interpret the metric families

| Family | Meaning and limits |
| --- | --- |
| `wdrr_partition_*` | Stored pending, leased/unstarted reservations and ceilings, paused/draining mode, coordinator-live observation, and database observation time per deployment alias. Counters are not reconciled. Existing leases may exceed a decreased concurrency ceiling. Coordinator-live is not caller authority or process-health proof. |
| `wdrr_eligibility_*` | Fixed budget, classified count, completeness, sampled eligible and per-reason blocker counts, observation time, and optional sampled oldest readiness age. Blockers overlap; partial counts are not partition totals. Age is since persisted readiness, not continuously eligible duration. |
| `wdrr_outbox_*` | Fixed budget, sampled backlog, completeness, sampled ready, not yet eligible, claimed and exhausted deliveries, observation time, and optional sampled oldest creation age. An incomplete zero-ready prefix cannot prove publisher idleness. Future creation timestamps clamp age to zero. |
| `wdrr_recovery_batches_total` | Process-local returned batch successes/failures, labeled by seven fixed categories and outcome. An empty successful batch still increments completed. |
| `wdrr_recovery_observed_transitions_total` | Transitions returned by successful batches to this process, by category. This is not an exact durable committed total. |
| `wdrr_recovery_cycle_timeouts_total` | Process-local timed-out recovery cycles; some work may already have committed. |

The `wdrr_outbox_not_yet_eligible_deliveries` gauge counts reusable unclaimed
deliveries created after the database observation time. The ready, not yet
eligible, claimed and exhausted gauges sum to `wdrr_outbox_sampled_deliveries`.

Every database read has its own observation timestamp. The combined scrape is
not one cross-scope snapshot. Omitted oldest-age series mean no sampled oldest
value, not zero age or zero backlog. Use sample completeness with counts and age.
A scrape fails as a whole when a configured target is missing, any read fails,
or an observation is malformed. Previously gathered values are not emitted as a
partial success. Monitor scrape success separately from observed zeros.

Prometheus stores numeric samples as floating point. Very large integers may
round; use the JSON diagnostics and locked audited commands for exact counters
and repair. Do not sum database gauges across exporters that inspect the same
underlying partition/outbox: they are repeated observations of the same state.
Local recovery counters can reset on restart, omit unreturned commits after
errors/timeouts, and are read independently. Use reset-aware counter queries and
keep the process/instance identity supplied by the scraper.

## Wire local recovery observations

Keep the existing `RecoveryRunner` construction and pass the same local counter
object to its observed entry point and the metrics router:

```rust,ignore
let recovery_metrics = Arc::new(RecoveryMetrics::default());
let app = operational_metrics_router(
    metrics_authorizer,
    inspection,
    metrics_settings,
    recovery_metrics.clone(),
);
// Application hosting supplies the stop receiver and owns both lifetimes.
recovery_runner.run_observed(&mut stop, recovery_metrics.as_ref()).await?;
```

`recover_once_observed` serves application-driven bounded passes. Existing
`run`/`recover_once` entry points retain their behavior and omit observations.
A zero local counter can mean no observed results, an unwired runner, or a
stopped process; it does not prove the absence of work. Observers receive no job,
user, token, or error body. Custom observers must be fast, nonblocking, and
nonpanicking. No telemetry result participates in a durable recovery decision.

## Run the recovery drills

The [operator console fixture](../../examples/operator-console/README.md#disposable-scheduler-fixture)
composes diagnostics, repair, eligibility, and metrics with synthetic access
policies for manual exploration.

The recovery drills exercise real PostgreSQL adapters and runtimes against
isolated fixtures, with metrics observed through the HTTP router:

```sh
cargo test -p wdrr-scheduler-management --test recovery_drills -- --ignored --test-threads=3
```

Use Docker with `WDRR_TEST_DATABASE_URL` unset so each test owns a disposable
database. The explicit URL alternative requires a fresh dedicated database per
test. Fault-injection SQL in the tests is fixture setup, not a production
recovery command or an exposed HTTP capability.

| Drill | Expected proof |
| --- | --- |
| Coordinator loss/takeover | Coordinator-live changes from expired to live, fence advances, stale preparation is rejected, and the current worker lease remains valid. |
| Stalled unstarted worker | Expired handoff releases reservations once, preserves FIFO/attempt count and rate slots, refunds bounded credit, and rejects the old worker token. A later batch error preserves the earlier returned transition in local counters. |
| Handler-budget exhaustion | The outer handler timeout retains a started lease and uncertain external outcome. Recovery before expiry does nothing; after expiry it schedules one retry without inventing terminal events or calling the provider again. |
| Recovery cycle timeout | A stalled batch produces a cycle timeout without a fabricated returned batch result. Stop handling remains bounded, with no job transition inferred from telemetry. |
| Publisher outage | Metrics distinguish ready and claimed backlog. Recovery retries the same delivery ID, acknowledges publication, and empties backlog without inferring lifecycle-recovery transitions. |
| Read-only scrape | All gauges can be read with read-only connections and leave jobs, queues, policies, counters, rates, outbox, and audit unchanged. |

The handler-budget drill deliberately stalls the entire application handler.
It does not classify an application/provider-client timeout. The runtime
`claim_worker` tests separately verify that applications can catch their own
transport timeout and return either retryable or terminal failure before the
outer handler budget expires.

These deterministic fixture drills validate library fencing, recovery, metrics,
and shutdown behavior. They do not exercise network partitions, Kubernetes
failover, HPA, production backup restore, or downstream provider side effects.
Use the [hosting/recovery runbook](recover-workers.md) to plan application-owned
operational rehearsals and reconcile uncertain external results.

The separate [concurrent resilience fixtures](../../crates/wdrr-scheduler-runtime/benchmarks/concurrent_resilience.md)
add worker loss, coordinator takeover and one scoped writer connection
interruption alongside admissions and ClaimWorker execution. They verify durable
recovery/accounting without adding metrics APIs or replacing application-owned
database failover, uncertain-commit and provider-idempotency rehearsals.

A completion-specific drill also interrupts the writer after a handler success
and verifies same-attempt completion/replay through fresh connections. Its
control lock makes the failure pre-commit; it is not an ambiguous-commit or
database-failover rehearsal. Applications retain known success results and
completion identity rather than invoking providers again to resolve storage errors.

The committed-response-loss drill additionally returns Unavailable to the worker
after a real terminal commit, using a test-only completion-port adapter. This
illustrates that the same storage error can leave a leased job or an already
succeeded job. Resolve durable state or repeat the retained completion identity;
repository-port response suppression does not replace wire-level failover drills.


## Runtime operation tracing

Enable the runtime crate's default-disabled `tracing` Cargo feature to observe
operations with an application-installed subscriber. Existing constructors and
runtime behavior remain unchanged. The crate installs no subscriber or exporter
and makes no telemetry network connection. Applications can bridge those spans
to their selected OpenTelemetry stack at their hosting boundary.

| Span | Boundary |
| --- | --- |
| `wdrr.pool.run` | One pool run; `lanes` records the configured lane count |
| `wdrr.partition.run` | One worker lane, including polling and shutdown drain |
| `wdrr.partition.dispatch` | One acquisition/preparation/claim opportunity |
| `wdrr.worker.execute` | One claimed handoff, handler and durable outcome |
| `wdrr.outbox.run` | One continuous publisher loop |
| `wdrr.recovery.run` | One continuous recovery loop |
| `wdrr.recovery.cycle` | One bounded pass across recovery categories |
| `wdrr.retention.run` | One continuous bounded retention loop |

Only the pool lane count is recorded as a dynamic field. Span names are fixed;
arguments, return values and errors are skipped. Identities, tokens, payloads,
credentials and application error codes are not exported by this instrumentation.
Inspect application-added fields separately. Subscriber filtering and sampling
are application responsibilities.

Async spans enter only during future polling and exit during awaits. Their
elapsed lifetime still includes await time, polling delay and shutdown drain;
it does not measure pure SQL work, provider transport latency or process
liveness. Use the existing bounded gauges and recovery observations for their
documented purposes. Decision 0106 now implements runtime histograms and exporter/
dashboard references below. Representative overhead validation remains separate.

Run the feature capture check with:

```sh
cargo test -p wdrr-scheduler-runtime --features tracing --test tracing
```

The test supplies a local per-future subscriber, stopped runners, closed storage
and synthetic application inputs. It checks actual span names, the allowed field,
balanced enter/exit and subscriber isolation without connecting or publishing.


## Optional runtime span histograms

Enable runtime `telemetry` (which implies `tracing`) and supply your application's
OpenTelemetry Meter to `RuntimeMetricsLayer::new` with `RuntimeHistogramBounds`.
The compiled Rust example shows scoped subscriber composition. Attach that
subscriber to the application's actual runner futures and spawned lanes; no
library provider, subscriber, exporter or global installation occurs. Install one
metrics layer per subscriber. A missing/filtered subscriber can omit observations.
SDK aggregation, temporality, export, fixed deployment resource attributes,
transport budgets/TLS/credentials and flush/shutdown belong to the application.
The runnable [SDK/exporter/dashboard reference](../../examples/telemetry/README.md)
is implemented under 0106 and validated against the real local pipeline.

The OpenTelemetry instrument `wdrr.runtime.span.duration` uses seconds and one
fixed attribute `operation`: `partition_dispatch`, `worker_execute`, `handler`,
`recovery_cycle`, `outbox_dispatch`, or `retention_pass`. Only exact runtime span
names/targets match; no span fields/events, user/job/provider IDs, token, body or
application error value becomes a metric label. Choose 1–32 finite positive
strictly increasing bucket boundaries in seconds. The library supplies no bucket
or alert/SLO defaults. Backend conversion of OTel names/units is application-owned.

These distributions describe elapsed local span lifetimes, including awaits,
errors, timeouts and dropped futures. Histogram count is locally closed spans,
not successful durable transitions or exact provider calls. An unpolled future,
process crash, retained span reference, filter or dropped export can change
coverage or closing time. Nested worker/handler durations overlap; do not add
them. Handler duration is its generic outer budget, not provider transport timing.
Long-lived run/pool spans are excluded. Missing data does not prove idle or healthy
work, and local histograms confer no execution or recovery authority.

These metrics are separate from the existing authenticated `/metrics` response;
no constructor, route, scrape authorization or database observation changes.
Keep reset-aware process identity and database sample completeness when combining
views. Deployment overhead, useful bucket selection and alert thresholds require
the later application workload/SLO validation; no production result is inferred.


## Run the exporter and dashboard reference

See [the reference workflow](../../examples/telemetry/README.md) for explicit
stdout or OTLP commands and the pinned loopback-only Collector/Prometheus/Grafana
stack. The finite example calls real dispatch entry points through synthetic
ports and emits three closed spans, including an error result. It creates no jobs,
provider calls, database or library globals. The application owns separate SDK
providers, explicit buckets/resources/budgets, retry choice and best-effort full
flush/shutdown after its future drains. SDK/exporter/bridge dependencies stay
example-only. Stdout may print the same cumulative snapshot during flush and
shutdown; do not add snapshots as independent counts.

The runtime dashboard uses per-operation/process counts, reset-aware rates and
elapsed-lifetime distributions. The management dashboard retains per-exporter
series and visible sample completeness to avoid summing repeated durable gauges.
Its empty panels in the demo are expected: applications must supply their own
authorized management scrape and secret/TLS configuration. No existing global
metrics permission is bypassed and no route contract changes.

`python3 scripts/check-telemetry.py --docker` validates real OTLP metrics/traces,
Prometheus count 3, bucket boundaries, resource-label conversion, both provisioned
Grafana dashboards and every query/datasource. It also checks unavailable-exporter
failure and removes only its unique disposable project. Initial Grafana migration
uses a broad bounded readiness guard rather than an application startup promise.
The manual local reference enables anonymous Viewer access on loopback and uses
synthetic single-instance resource values. Replace those choices for application
hosting; no representative overhead, alert threshold or production acceptance is
established. Dedicated load execution remains deferred under 0094.
