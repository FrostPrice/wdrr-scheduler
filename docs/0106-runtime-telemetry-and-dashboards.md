# 0106 — Application-owned runtime telemetry and dashboards

Status: Implemented reference integration; application deployment/overhead acceptance remains separate.

## Context

M5.05 still requires OpenTelemetry integration, useful histograms and dashboard
artifacts. Existing authenticated bounded management scrapes describe database
observations and process-local returned recovery results. Optional tracing (0088)
exposes async operation spans but does not supply a metrics layer or exporter
example. Neither must become scheduling authority or install a backend globally.

## Decision

Add a default-disabled runtime `telemetry` feature building on `tracing`, the
OpenTelemetry metrics API and tracing-subscriber. No telemetry framework enters
core, PostgreSQL or management. Applications supply their own Meter and install
`RuntimeMetricsLayer` in their own subscriber. No library global, SDK provider,
exporter, collector connection, sampler or flush/shutdown policy is installed.
SDK/exporter helpers stay example/test-only.

Record one histogram, `wdrr.runtime.span.duration`, with seconds as its unit and
one attribute `operation`. Its six fixed values describe partition dispatch,
worker execution, handler future, recovery cycle, outbox dispatch and retention
pass. Match exact runtime span names and targets, ignore all fields/events and
other spans. Add three fixed-name, skip-all spans for handler, outbox dispatch and
retention pass; retain all existing tracing/privacy behavior. No job/user/tenant/
provider/token/body/error-code label is added. Applications own fixed deployment
resource attributes and collector access, and must not add unbounded identities.

Elapsed span lifetime includes awaits and local scheduling until close. Histogram
count means locally closed spans, including errors, timeouts and dropped futures;
it is not success count, durable transition count, exact call count, provider
transport latency, exclusive CPU time or proof of liveness. A filtered/missing
subscriber, sampling/filtering, dropped telemetry, delayed span references or a
process crash can change coverage/timing. Nested worker/handler timings overlap
and must not be summed. Long-lived run/pool spans are not histogrammed.

Require explicit histogram bucket boundaries: 1–32 finite positive strictly
increasing seconds. No deployment buckets or SLOs are defaulted. Applications own
SDK aggregation/export temporality, resource cardinality, collection cadence,
transport timeouts/TLS/credentials, shutdown and backend-specific conversion.
Instrumentation is local and non-authoritative; it must not hold entered guards
across await or change durable timing, outcome classification or retry policy.

Supply runnable application examples for stdout and optional OTLP exporter/trace
composition without installing library globals, plus a collector/Prometheus and
Grafana reference workflow. Use synthetic resources and explicit example-only
budgets. Dashboard queries must preserve process-local versus repeated database
observation semantics and sample completeness, and must not invent production
alert thresholds or claim production acceptance.

## Acceptance checklist

- [x] Optional metrics layer, explicit validated buckets, exact fixed operations
  and bounded privacy-preserving SDK observations.
- [x] Three async operation spans retain feature-disabled behavior, timeout/drop
  semantics and existing scheduling paths.
- [x] Public runtime/SDK tests cover actual operation spans, errors/cancellation,
  boundaries, unrelated spans/fields, non-overlapping subscriber contexts and
  deterministic histogram counts/buckets without a global installation.
- [x] Runnable stdout/OTLP application examples and collector/dashboard artifacts
  with validation, explicit ownership and no invented deployment SLOs.
- [x] Default/all-feature dependency, CI, docs/operations and milestone evidence.

## Consequences

Applications can observe local runtime elapsed distributions and combine them
with existing authenticated bounded management metrics. Neither view establishes
execution authority, exact durable totals or completed recovery. Representative
export overhead, workload-derived buckets/alerts and production deployment
acceptance remain external and deferred load gates under 0094. Reporting/history
and other main requirements remain separate.

Implementation follows the primary [OpenTelemetry metrics API](https://docs.rs/opentelemetry/0.33.1/opentelemetry/metrics/index.html)
and [tracing subscriber Layer contract](https://docs.rs/tracing-subscriber/0.3.23/tracing_subscriber/layer/trait.Layer.html).
Related: [0080](0080-operational-metrics-and-recovery-drills.md),
[0088](0088-runtime-tracing.md), [active design](0002-wdrr-scheduler-design.md),
[main inventory](implementation-status.md).


## Current library evidence

Contract `64d589a`, metrics layer `ec25a51`, bounded operation spans `3bb2bf5` and
operating/CI guidance `d2d909c` implement the library slice. Eight SDK consumer
checks verify exact bucket/count/attribute behavior, privacy from fields/events,
all six actual runtime operations, error/drop/timeout observations, independent
scoped subscribers and safe duplicate installation. Default runtime compilation
excludes telemetry frameworks; SDK is dev-only and core remains dependency-free.

Ordinary nextest runs passed 28 checks without features and 37 with telemetry,
including existing tracing privacy capture. Both ordinary selections skipped 50
ignored database/load tests. Two deterministic load-profile input/order unit
checks are included in those ordinary totals; no load workload or dedicated
ignored dispatch/retention trial ran. A separate bounded selection passed three
real PostgreSQL regressions with telemetry enabled: worker success/outbox commit,
handler-budget exhaustion preserving a started lease, and stalled-publication
shutdown leaving the claim unacknowledged. This is not a full ignored-suite run.

Workspace all-target/all-feature check and Clippy, three runtime doctests,
formatting, production dependency audit, workflow YAML and changed Markdown links
passed. Hosted CI is not claimed. The exporter/dashboard artifacts were pending at
that library checkpoint; their final implementation evidence follows below. The
broader main goal and deferred load/deployment acceptance remain open.


## Exporter and dashboard completion evidence

The runnable application (`c0b629c`) owns stdout or OTLP/HTTP metrics and traces,
explicit synthetic resources/buckets, transport timeout/retry/queue settings,
scoped subscriber and full flush/shutdown attempts. Exporter/TLS/SDK/bridge
packages remain dev-only; independent default runtime compile and metadata audit
confirm no production dependency drift and core remains dependency-free.

The pinned Collector/Prometheus/Grafana reference and validator (`8e601d0`) provide
two provisioned dashboards and nineteen PromQL targets. The exact CI command,
`python3 scripts/check-telemetry.py --docker`, passed locally. It verified three
actual dispatch traces and cumulative histogram count 3 on stdout, sanitized
unavailable-exporter failure, Collector configuration, Prometheus configuration/
exposition, real OTLP count/buckets/resource labels, three Collector debug traces,
both Grafana dashboards, every query and Grafana's live Prometheus datasource.
The default scrape preserves resource job/instance as exported_job/exported_instance;
validation checks their values. Numeric buckets account for Prometheus canonical
float spelling. The initial Grafana migration uses a bounded 120-second readiness
guard, not an application startup target. The unique project's containers/data
were removed after validation.

The management reference deliberately has no application target; its valid empty
queries do not establish populated management panels, application authentication,
production deployment or observation completeness. Applications configure their
own authorized scrape. Dashboard semantics preserve per-exporter durable gauges,
sample completeness and reset-aware local counters without alert/SLO thresholds.

Operating/CI guidance (`16db712`) adds an independent reference validation job.
Eight SDK checks, existing tracing privacy capture, workspace all-target/all-feature
check and Clippy, eight workspace doctests, formatting, static reference checks,
workflow parsing, dependency audit and documentation links passed locally. No
hosted workflow run, dedicated load workload, representative exporter overhead,
production alert selection or deployment acceptance is claimed. M5.05's reusable
implementation/reference deliverables are now present. Reporting/history,
hosting/control-scope reconciliation, final whole-project functional checks and
external gates remain in the main inventory.
