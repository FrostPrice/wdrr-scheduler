# 0009 — Outbox body limit contract

Status: Accepted for the Milestone 1 outbox-contract slice. Superseded by: none.

## Context

An unconstrained event body can inflate durable outbox storage and publication
work. The initial publisher port carries opaque bytes but has no persistence
path or default body-size policy yet.

## Decision

- `OutboxLimits` holds a positive, PostgreSQL-`BIGINT`-bounded maximum body
  length. No numeric default is embedded in the crate; Milestone 0 must choose
  deployment-specific limits and retention policy.
- A future repository validates each **new** `OutboxEnvelope` against the
  configured limit before inserting the event in the same transaction as its
  job transition. An oversized body rejects that transition atomically; it
  must not commit a terminal job state without its required outbox record.
  Required lifecycle events must have an encoding that fits the configured
  limit; a rejected transition needs an operationally visible error and retry
  after policy or encoding is corrected, never silent event truncation.
- Publication does not revalidate body size. An event already committed under
  an older policy remains deliverable after the configured limit shrinks.
- This validation concerns byte length only. Applications remain responsible
  for event encoding, versioning, and sensitive-data policy.

## Consequences

The current crate exposes the validator but has no outbox repository or
publisher loop, so it cannot enforce the persistence boundary yet. The future
repository must call it on every new event path and test atomic rejection and
publication after a limit change. A size cap does not replace outbox backlog,
retention, or database-capacity controls.

See the [publisher boundary](0008-outbox-publisher-boundary.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
