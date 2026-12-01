# 0080 — Operational metrics and recovery drills

Status: Implemented Milestone 5 operational metrics and fixture recovery drills.
Extends [0079](0079-bounded-partition-eligibility-diagnostics.md) on the existing
operations capability branch.

## Decision

Add an opt-in `operational_metrics_router` exposing `GET /metrics` in Prometheus
text 0.0.4. A separate global `MetricsAuthorizer` verifies credentials and grants
visibility across the explicitly configured partitions, global outbox, and shared
process-local recovery observations (which may span other partitions). Other
partition/job, capacity, or outbox grants imply no metrics permission. Authorization
precedes query validation and storage. Queries are closed: no request parameters.
Errors retain sanitized JSON, no-store, and Bearer challenge; successful scrapes
use `text/plain; version=0.0.4; charset=utf-8` and no-store.

Configuration fixes at most sixteen unique partition targets and unique deployment
aliases at construction. Alias names are 1–32 ASCII letters/digits/underscores,
starting with a letter. They are deployment/provider aliases, never user/job IDs.
Only these bounded aliases and static reason/category/outcome labels appear in
exposition; actual namespace/tenant/provider identities and mutation tokens do not.
Applications own hosting, request/lock timeouts, scrape credentials, and TLS.

Reuse existing partition-health, bounded eligibility, and global outbox-health
ports. Samples have fixed typed construction-time budgets, not caller-controlled
scrape queries. Expose stored pending/lease/unstarted usage and ceilings,
paused/draining state and coordinator-live observation; sampled eligibility counts,
blockers and readiness age; sampled outbox readiness/claims/exhaustion and age.
Export explicit sample limits, sampled counts, completeness, and separate database
observation timestamps. Different reads are separate snapshots; no cross-scope
atomic snapshot, reconciliation, execution authority, or drain completion is
implied. Incomplete observations remain sampled metrics, never estimated totals.
Absent eligible/outbox oldest age is omitted rather than fabricated as zero.
Future stored outbox creation timestamps clamp oldest age to zero.
Wide integer values may lose precision in Prometheus floating-point storage and
must never be used as repair values. All-or-error scrapes emit no partial metrics
on missing targets, malformed adapter observations, or unavailable repositories.

Add a transport-neutral, synchronous `RecoveryObserver` port to core. Recovery
runner `recover_once_observed` and `run_observed` methods preserve existing entry
points and literal construction. Notify after each returned successful/failed
batch and on cycle timeout; never decide durable scheduling from observations.
Observers must be fast, nonblocking, and nonpanicking. They receive only a fixed
category, success/failure, and observed transition count, without identities or
error payloads. Management `RecoveryMetrics` implements this port with bounded
saturating atomic counters. Applications explicitly share it with their local
recovery runner and metrics router; no production runtime/management dependency
is added. Counters are local process observations, reset on restart, and are not
exact committed totals: failed or timed-out batches can have partial commits that
were not returned. Earlier returned successes remain counted after a later error.

Use fixed metric families with HELP/TYPE metadata, base time units in seconds,
and `_total` suffixes for counters, following the official
[exposition format](https://prometheus.io/docs/instrumenting/exposition_formats/)
and [naming guidance](https://prometheus.io/docs/practices/naming/).
No new crate, production dependency, migration, background sampler, or metrics
SDK is needed for this bounded fixed-family exporter. Shared Utoipa registration
adds a matching metrics profile; generated collection checks support text success
responses alongside existing JSON operations.

## Recovery drills and acceptance checklist

- Test cardinality/configuration bounds, label safety, text format, independent
  global authorization before storage, no query overrides, sanitized all-or-error
  scrapes, absent age, partial/complete samples, and constructor/profile isolation.
- Test observer success/failure/timeout behavior and local counter semantics,
  including partial cycles, repeats, saturation, and concurrent increments.
- PostgreSQL drills connect real metrics observations to coordinator takeover,
  stalled unstarted worker recovery, handler-budget exhaustion with uncertain started
  execution, and publisher outage/recovery using stable delivery IDs. Faults are
  injected only in disposable fixtures; assert fencing, unchanged FIFO/credit
  rules, once-only releases, bounded shutdown, and metric/sample meaning.
- Keep schema/collection drift checks and real HTTP scrape assertions. Extend
  operator runbooks with reproducible drill commands, expected observations, and
  limits: local fault injection is not deployment chaos or backup-restore proof.
- Retain contract, implementation with Rust tests, live workflow, and separate
  verified milestone commits on the same branch. Record unrun checks explicitly.

## Consequences

Applications can scrape bounded operational observations and rehearse recovery
without granting scheduling authority or exporting per-user cardinality. Scrapes
can fail when any configured scope is unavailable; Prometheus `up` and
application-owned request timeouts distinguish scrape failure from an observed
zero. OpenTelemetry integration, histograms, dashboards, deployment failure drills,
and a dedicated runnable production management service remain separate work.

## Implementation evidence

Core exports the object-safe recovery observation port. Runtime observed entry
points preserve existing construction and default behavior while reporting each
returned batch before continuing. Management exports fixed Prometheus families,
bounded immutable target settings, independent global authorization, and local
atomic counters, with no production runtime/PostgreSQL dependency. Shared JSON/
metrics validators retain sample semantics. Rust tests cover public composition,
cardinality and alias safety, metadata/series, authorization, all-or-error failure,
empty ages, partial samples, multiple targets, atomic concurrency/saturation, and
real PostgreSQL fault/recovery scenarios. Read-only scrapes preserve all durable
state. The operator runbook documents interpretation, wiring, and drill commands.

The real Axum/PostgreSQL collection passes 121 requests and 533 assertions,
including the authenticated text scrape and JSON error/refusal paths. The shared
runner retains existing JSON schema checks and validates Prometheus metadata,
unique finite series, fixed aliases, partial outbox completeness, held queue
observations, and local counter meaning. Local collection lint and both generated
artifact drift checks pass.
