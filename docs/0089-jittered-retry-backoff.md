# 0089 — Bounded jittered retry backoff

Status: Core delay policy implemented; runtime adapter planned.

## Context

The attempt budget and durable live retry transition exist, but applications
currently implement every delay algorithm through `WorkerDecisions`. Milestone 4
requires bounded jittered backoff. A reusable algorithm must not choose deployment
defaults, classify provider failures, supply hidden randomness or override durable
lease, cancellation, FIFO and business-deadline checks.

## Decision

Add a pure `RetryBackoff` to core with explicit positive initial and maximum
ceilings. Reject an initial duration above the maximum. Round both ceilings up
to whole microseconds and refuse values outside PostgreSQL's positive signed
BIGINT microsecond range. No defaults are selected.

After started attempt `n` (one based), the ceiling is
`min(maximum, initial * 2^(n-1))`, computed without overflow or an attempt-sized
loop. Equal jitter chooses a whole-microsecond delay between the ceiling's rounded
up half and its full value, inclusive. The caller supplies a `u64` fraction:
zero selects the lower endpoint and `u64::MAX` the upper endpoint, with integer
interpolation between them. This is a deterministic transform, not a random
number generator or a promise of uniform discrete samples. Applications supply
fresh appropriate samples; fixed samples are useful for reproducible tests.
The minimum delay is one microsecond, including for a one-microsecond ceiling.

Add an opt-in runtime `BackoffDecisions` adapter around existing
`WorkerDecisions`. Delegate event construction unchanged and replace only the
retry-delay callback with the validated policy and a caller-owned synchronous
`RetryJitterSource`. The source must be quick, nonblocking and thread safe. It
receives no job/payload/identity and must not panic. The adapter does not change
existing worker constructors or callbacks unless explicitly selected.

The worker still requests delay only for a reported retryable result with
remaining attempt budget. PostgreSQL decides whether that delay fits the current
business deadline and whether the lease/cancellation state permits retry.
Recovery runner batch delays remain explicit application inputs; this adapter
applies to live worker retries, not an invented per-job recovery policy.

## Acceptance checklist

- [x] Public core tests cover validation/rounding, jitter endpoints, capped growth,
  one-microsecond delays, large attempt numbers and overflow boundaries.
- [ ] Runtime adapter tests verify event delegation and source usage without
  replacing application failure classification or durable retry checks.
- [ ] Real PostgreSQL worker tests verify jitter endpoints reach the durable
  readiness transition with FIFO, attempts, reservations and no terminal outbox.
- [ ] Existing worker cancellation, exhausted budget and deadline behavior remain
  covered; core stays free of randomness, clocks, SQL and async dependencies.
- [ ] Update application wiring guidance and milestone evidence separately.

## Consequences

Applications can compose a supported delay policy instead of duplicating its
arithmetic. Numeric values and jitter distribution remain application decisions.
This does not implement transaction-deadlock retry, provider timeouts, automatic
terminal replay, quarantine or new HTTP policy controls.
