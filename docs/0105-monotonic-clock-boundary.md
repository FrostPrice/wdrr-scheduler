# 0105 — Monotonic application clock boundary

Status: Implemented for local cache residency.

## Context

M1.08 still names a clock interface, while durable correctness explicitly uses
PostgreSQL time. The recoverable cache now needs deterministic local expiry and
clock-regression tests. An unused wall-clock trait, or injecting a process clock
into SQL scheduling, would not resolve that requirement safely.

## Decision

Expose a transport-neutral core `MonotonicClock` port returning elapsed
`std::time::Duration` from an instance-local arbitrary origin. Implementations are
thread-safe, nonblocking and nonpanicking. The origin must remain stable for the
clock instance, and production readings must not decrease. Elapsed values are not
Unix timestamps and cannot be compared across instances, serialized as durable
authority or substituted for PostgreSQL clocks.

The optional cache member supplies `SystemMonotonicClock` backed by a private
`std::time::Instant` origin. Applications supply it explicitly or provide a test
clock. L1 expiry/remaining residency use that same instance. If a reading moves
backward, invalidate memory entries and reject fills begun in an earlier clock
generation; a later successful source read may repopulate the cache. Exhausting
an invalidation generation conservatively disables memory publication. No cache
failure changes durable scheduling or fabricates a source result.

Source-read timeouts remain cooperative async runtime budgets, independent of
the injected expiry clock. Cache capacity/TTL/timeouts and refresh batch budgets
are explicit positive validated values, not deployment defaults. Minimum policy
versions apply only to versioned policy keys and cannot certify live counters.
Cache reads always expose source/memory/Redis provenance; existing authenticated
HTTP constructors do not silently acquire cached reads.

No PostgreSQL writer or authoritative selection port accepts this clock. All
claim/start/fence/token, deadline, rate and recovery checks retain server time.
This interface satisfies the planned generic clock boundary through an actual
non-authoritative consumer without weakening the durable-time invariant.

## Acceptance checklist

- [x] Public object-safe core clock contract and external-consumer test.
- [x] Standard cache clock, explicit bounds and request/version-floor contracts.
- [x] L1 expiry, remaining residency, rollback/in-flight-fill and source timeout
  tests demonstrate the boundary in use.
- [x] Dependency/authority audit, operations and milestone evidence.

Related: [cache projections](0104-recoverable-cache-projections.md),
[correctness guide](../.github/agent-guides/correctness.md),
[active design](0002-wdrr-scheduler-design.md).


## Verification evidence

Contract `1318b02` exposes the object-safe dependency-free port and validates
explicit settings and policy requests. Implementation `bca4519` uses the supplied
clock for L1 residency, with fourteen external behavior checks including backward
readings, old in-flight fills, exact expiry, explicit clear, timeout/cancellation
and overflow. Operating guidance is recorded in `782f8b1`. The source timeout uses
Tokio time independently of injected readings. Core has no normal dependencies;
no PostgreSQL writer accepts the port. Workspace all-target/all-feature checks and
Clippy, 35 cache consumer checks, the core clock test and both compiled cache
examples passed. This resolves M1.08's clock interface through a real consumer;
it does not complete Redis/cache acceptance or deferred deployment/load gates.
