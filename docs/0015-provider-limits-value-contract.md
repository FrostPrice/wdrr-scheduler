# 0015 — Provider limits value contract

Status: Accepted for a Milestone 1 structural contract. Superseded by: none.

## Context

[Decision 0014](0014-provider-rate-and-concurrency.md) separates the provider
start-rate ceiling from the provider in-flight ceiling. Applications need a
validated, transport-neutral way to supply both values without implying that
the scheduler can yet enforce them. Milestone 0 has not selected deployment
defaults or operational maxima.

## Decision

- `ProviderLimits` represents one provider partition's positive start
  interval and positive `max_in_flight` count. Its constructor takes a Rust
  `Duration` and a `u32`; no default is supplied. This is distinct from
  `SchedulerConfig`, which holds crate-wide admission and WDRR bounds.
- The start interval is rounded **up** to whole microseconds and stored as a
  positive integer no larger than PostgreSQL `BIGINT`. The accessor returns
  the normalized interval. Thus a sub-microsecond input cannot silently
  become zero or a shorter interval. The schema and
  [attempt-start transaction](0029-fenced-attempt-start.md) preserve this
  normalized value.
- `max_in_flight` counts leased provider reservations, including those whose
  attempts have not started. `ProviderLimits` does not allocate permits,
  authorize starts, manage versions, or change policy at runtime. Durable
  configuration and transactional enforcement remain Milestones 2–4.

## Consequences

The two ceilings can be configured independently through the public crate
facade, while zero and unrepresentable intervals fail validation. Tests cover
rounding, independent values, and the largest representable interval. The
chosen microsecond representation is a storage contract, not a useful
production default; Milestone 0 must still choose sensible ranges and the
unstarted-lease handoff. No PostgreSQL schema, worker, or rate limiter is
implemented by this value type.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
