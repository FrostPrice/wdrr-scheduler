# 0088 — Opt-in runtime tracing

Status: Accepted contract; implementation planned.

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

- [ ] Default and feature-enabled runtime builds preserve scheduling APIs and
  behavior, with no telemetry framework dependency in core.
- [ ] Async runtime entry points use fixed span names and skip all arguments,
  return values and error bodies.
- [ ] Subscriber capture verifies actual runner spans and allowed fields using
  synthetic private-looking application inputs; no storage or publication occurs
  when shutdown was already requested.
- [ ] Document subscriber ownership, operation boundaries, measurement limits and
  feature-enabled verification. Run runtime tests in both feature modes.

## Consequences

Tracing becomes an application-composable integration point without changing
PostgreSQL scheduling authority, HTTP contracts or durable state. Histograms,
OpenTelemetry exporter wiring, deployment dashboards and representative overhead
validation remain separate required work in the overall completion checklist.
