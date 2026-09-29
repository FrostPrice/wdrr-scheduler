# 0016 — User start-rate value contract

Status: Accepted for a Milestone 1 structural contract. Superseded by: none.

## Context

The active design gives each effective user a configurable start-rate scope
independent of a provider partition. The existing
[provider limits contract](0015-provider-limits-value-contract.md) validates a
positive smooth start interval, but did not provide an equivalent user-rate
value. The two rates must not diverge in precision or validation behavior.

## Decision

- `UserRateLimit` holds one positive minimum interval between authorized
  starts for a scoped effective user. It accepts a Rust `Duration`, rounds up
  to whole microseconds, and rejects a value larger than PostgreSQL `BIGINT`
  microseconds. It has no deployment default or operational maximum yet.
- Provider and user intervals use one private validation representation, so
  neither can silently round down or accept a zero interval. The existing
  `ProviderLimits` constructor and public accessor remain unchanged.
- `UserRateScope` continues to construct the rate key separately. For example,
  `tenant_global` uses the same user-rate key across two provider partitions
  in one tenant. The value type neither chooses a scope nor enforces a limit.
- The [PostgreSQL attempt-start transaction](0029-fenced-attempt-start.md) authorizes both provider
  and scoped-user slots atomically. A candidate claim must not charge either
  slot; a value contract does not change the open unstarted-lease handoff in
  [decision 0014](0014-provider-rate-and-concurrency.md).

## Consequences

Applications can validate a user ceiling without tying it to a particular
provider or replica. Tests cover boundary values, conservative rounding, and
shared tenant-scoped keys across providers. Durable configuration, policy
versions, rate-state migration on scope changes, and transaction enforcement
remain future work; Milestone 0 still chooses operational ranges and defaults.
This change does not implement a rate limiter or the claim engine.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
