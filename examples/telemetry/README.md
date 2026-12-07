# Application-owned telemetry reference

This finite synthetic example composes the runtime's optional telemetry layer
with application-owned SDK providers and stdout or OTLP/HTTP exporters. It calls
the real `PartitionDispatch::dispatch_once` three times through synthetic ports:
two normal coordinator-unavailable results and one storage-unavailable result.
It never accesses PostgreSQL, admits/claims a job or calls a provider. Histogram
count is three closed spans, not three successful jobs.

The library installs no subscriber, SDK provider, exporter or collector. The
example attaches its subscriber only to its own future. Trace export is filtered
to runtime targets and omits source locations, thread metadata and inactivity
attributes. Runtime spans already skip application arguments/results/errors.
Metrics retain only six fixed operation values; the example supplies three
synthetic resource attributes through an empty Resource builder. No real identity
or credentials belong in these public files.

## Run stdout or OTLP

From the repository root:

```sh
cargo run --locked -p wdrr-scheduler-runtime --features telemetry --example runtime_telemetry -- --stdout
```

Stdout is for local inspection; its SDK-specific debug format is pinned by the
lockfile and can change on upgrades. It prints three dispatch traces and a
cumulative `wdrr.runtime.span.duration` histogram in seconds, with `operation`
`partition_dispatch` and count 3. An explicit final flush and shutdown may emit
the same cumulative count twice; do not add those snapshots.

For the disposable loopback-only stack (Docker Compose required):

```sh
docker compose -p wdrr-telemetry-demo -f examples/telemetry/compose.yaml up -d
cargo run --locked -p wdrr-scheduler-runtime --features telemetry --example runtime_telemetry -- --otlp http://127.0.0.1:4318
```

The OTLP argument is a Collector HTTP base URL; the example appends `/v1/metrics`
and `/v1/traces`. The example enables HTTPS with Rustls/platform trust, gives
each export attempt a two-second transport timeout and disables exporter retries.
Its trace queue holds at most 64 spans, with batches of 16; its explicit periodic
cadence is 60 seconds. These are synthetic example choices, not application
defaults or SLOs. The application drains its future before synchronous flush and
shutdown, attempts every teardown action even after an error and reports a
sanitized failure. SDK flush/shutdown behavior is not durable delivery proof.
All SDK/OTLP/stdout/bridge dependencies remain dev/example-only.

Applications select resource/instance identities, buckets, sampling/filtering,
aggregation/temporality, collector endpoints, TLS trust, credentials, transport
budgets, retries and termination policy. Replace the single-use
`example-instance` identity for actual replicas and propagate the scoped
subscriber to every spawned runner/lane. Do not interpret subscriber filtering or
missing metrics as idleness. The scheduler's handler budget is independent of
these exporter transport budgets.

## Inspect the local stack

```mermaid
flowchart LR
  Runtime["Synthetic runtime example"] -->|"OTLP metrics and traces"| Collector
  Collector -->|"scraped metrics"| Prometheus
  Collector -->|"traces"| Logs["Local debug log"]
  Prometheus -->|"queries"| Grafana
  Application["Optional authorized application scrape"] -.-> Prometheus
```

- Collector OTLP/HTTP: `http://127.0.0.1:4318`.
- Collector Prometheus exposition: `http://127.0.0.1:8889/metrics`.
- Prometheus: `http://127.0.0.1:9090`.
- Grafana: `http://127.0.0.1:3000`, folder **WDRR**. The local reference enables
  anonymous Viewer access and disables signup/login UI and analytics checks.
  Its host ports bind only loopback; application hosting/authentication is separate.

Collector traces go to its local debug log. Metrics use explicit
`UnderscoreEscapingWithSuffixes` translation and an allowlist of resource labels,
so the histogram becomes `wdrr_runtime_span_duration_seconds_{bucket,count,sum}`.
Collector resource `job`/`instance` labels are renamed `exported_job`/
`exported_instance` by the default Prometheus scrape; explicit `service_name` and
`service_instance_id` labels preserve application identity separately.
Prometheus scrapes every two seconds in this reference. The runtime dashboard
preserves per-instance operation series, closed-span counts, rates, mean and p95.
The one-shot demo provides count 3; rates/quantiles may be absent or undefined
without ongoing observations. A missing series is not replaced with zero.
Nested worker/handler lifetimes overlap and must not be added; no panel is a
provider-latency, liveness or durable-success indicator.

The bounded management dashboard is also provisioned, but intentionally has no
management target in this stack. Add your application's authenticated `/metrics`
scrape through application-owned configuration and secret files/service discovery.
The existing global metrics authorizer and permissions remain required. Its
panels retain `job`, `instance` and deployment `target` labels instead of adding
repeated database gauges across replicas. Eligibility and outbox sample
completeness stay visible beside bounded counts/ages; blockers overlap, readiness
age is not continuously eligible age, and missing ages are absent rather than
zero. Recovery rates use reset-aware process-local counters of returned results,
not exact committed totals. No alert thresholds or production SLOs are supplied.

All three services and their data are disposable. To stop the manual stack:

```sh
docker compose -p wdrr-telemetry-demo -f examples/telemetry/compose.yaml down --volumes
```

## Validate the workflow

```sh
python3 scripts/check-telemetry.py
python3 scripts/check-telemetry.py --stdout
python3 scripts/check-telemetry.py --docker
```

All modes require Docker Compose for configuration resolution; stdout also needs
Rust, and the Docker mode needs a running daemon. Static checks inspect pinned
Compose images, loopback/read-only configuration and
both dashboards' expressions against actual management metric names. Stdout
validation builds the example and checks real traces/counts and identity omission.
Docker validation first checks sanitized failure against a reserved non-listening
local exporter endpoint. It creates a unique disposable project with ephemeral loopback
ports, validates Collector/Prometheus configuration and exposition, checks real
OTLP histogram count/buckets/resource labels and three traces, reads both
provisioned Grafana dashboards, executes every query and checks Grafana's live
Prometheus datasource. Management queries can validly return no data until an
application scrape is supplied. The validator strips ambient `OTEL_*` settings
only from its fixture child environment, so private targets/headers cannot leak
into the local check. Cleanup removes only that unique project's containers/data.
The initial Grafana migration has a bounded readiness allowance independent of
any deployment SLO. These finite functional checks execute no load workload.

The pinned reference uses [Collector 0.166.0](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.166.0),
[Prometheus 3.16.0](https://github.com/prometheus/prometheus/releases/tag/v3.16.0)
and [Grafana 13.3.2](https://github.com/grafana/grafana/releases/tag/v13.3.2).
The [Collector exporter contract](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/exporter/prometheusexporter/README.md)
defines name translation and resource-label selection. Applications own deployment
upgrades, backend access/retention, overhead measurements and workload-derived
buckets/alerts. See [0106](../../docs/0106-runtime-telemetry-and-dashboards.md)
and the [metrics runbook](../../docs/operations/metrics-and-drills.md).
