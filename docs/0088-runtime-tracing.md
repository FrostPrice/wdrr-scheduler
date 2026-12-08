# 0088 — Opt-in runtime tracing

Status: Implemented runtime integration.

## Context

Milestones 1 and 5 require structured tracing and application observability.
Existing bounded Prometheus diagnostics and recovery counters do not expose
runtime operation spans. Runtime integrations must remain usable without a
particular collector or globally installed subscriber.

## Decision

Add a default-disabled `tracing` Cargo feature to the runtime crate. Instrument
worker execution, dispatch steps, partition lanes/pools, outbox and retention
loops, recovery loops and bounded recovery cycles with fixed `wdrr.*` span names.
Use async future instrumentation so spans are entered only while their futures
are polled; never hold an entered-span guard across an await.

Skip all Rust arguments, return values and errors. The only initial dynamic
field is the configured pool lane count. Do not record namespace, tenant,
provider, user, job, worker, owner, lease/delivery token, application reference,
payload, event body, credential or application error-code values. Application
subscribers may add their own deployment context subject to their own policy.

Applications install their subscriber and optional OpenTelemetry bridge/exporter.
The library installs no global subscriber, opens no telemetry connection and
selects no exporter, sampler, retention or backend. Span elapsed lifetime includes
awaits and is not database execution time, provider transport latency, exact
active processing time or liveness. Long-lived runner spans are distinct from
individual dispatch, worker and recovery-cycle spans. Existing metrics retain
their sample-completeness and returned-result semantics.

## Acceptance checklist

- [x] Default and feature-enabled runtime builds preserve scheduling APIs and
  behavior, with no telemetry framework dependency in core.
- [x] Async runtime entry points use fixed span names and skip all arguments,
  return values and error bodies.
- [x] Subscriber capture verifies actual runner spans and allowed fields using
  synthetic private-looking application inputs; no storage or publication occurs
  when shutdown was already requested.
- [x] Document subscriber ownership, operation boundaries, measurement limits and
  feature-enabled verification. Run runtime tests in both feature modes.

## Consequences

Tracing becomes an application-composable integration point without changing
PostgreSQL scheduling authority, HTTP contracts or durable state. Runtime
histograms and exporter/dashboard references are implemented separately under
0106; representative overhead and actual deployment acceptance remain external
work in the overall completion checklist.


Decision [0106](0106-runtime-telemetry-and-dashboards.md) now adds three fixed
skip-all bounded-operation spans: `wdrr.worker.handler`, `wdrr.outbox.dispatch`
and `wdrr.retention.pass`. They instrument their original timeout-bounded futures
and preserve outcome/timing behavior. The optional application-installed metrics
layer counts closed lifetimes for six fixed operations without reading fields;
long-lived run/pool spans are excluded. SDK observations do not imply durable
success, provider timing or liveness. Runnable exporter/dashboard references are
now implemented under that decision; deployment overhead remains separate.
