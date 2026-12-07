# 0106 — Application-owned runtime telemetry and dashboards

Status: Accepted; implementation in progress.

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

- [ ] Optional metrics layer, explicit validated buckets, exact fixed operations
  and bounded privacy-preserving SDK observations.
- [ ] Three async operation spans retain feature-disabled behavior, timeout/drop
  semantics and existing scheduling paths.
- [ ] Public runtime/SDK tests cover actual operation spans, errors/cancellation,
  boundaries, unrelated spans/fields, non-overlapping subscriber contexts and
  deterministic histogram counts/buckets without a global installation.
- [ ] Runnable stdout/OTLP application examples and collector/dashboard artifacts
  with validation, explicit ownership and no invented deployment SLOs.
- [ ] Default/all-feature dependency, CI, docs/operations and milestone evidence.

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
