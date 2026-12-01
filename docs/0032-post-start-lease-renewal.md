# 0032 — Bounded post-start lease renewal

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

The [claim transaction](0028-fenced-postgres-claim.md) creates an initial job
lease. After [attempt start](0029-fenced-attempt-start.md), a worker may need
to keep that lease while an external call runs. The maximum lifetime must
remain measured from the original claim, even if a worker renews repeatedly.

## Decision

- New claims persist `max_lease_expires_at`, calculated from PostgreSQL claim
  time and the validated `ExecutionTiming` maximum, capped by the business
  deadline. A forward migration adds the nullable field and a constraint;
  older leases without this field cannot be renewed.
- `LeaseRenewalRepository::renew` requires a positive, representable duration
  and the current worker, token, leased job, committed attempt marker, and
  attempt number. It uses PostgreSQL time and refuses an already expired job
  lease or business deadline. An unstarted claim is not renewable.
- The next expiry is `min(database_now + duration, max_lease_expires_at,
  business_deadline)`. An early or repeated request that cannot extend the
  current expiry returns `Unchanged`. Renewal does not release provider
  capacity, modify rate slots, increment the attempt count, or extend the
  handoff deadline. A final database-time check rolls back an update that
  becomes expired during the transaction.
- `StartedAttempt` keeps the initial claim snapshot. A worker tracks the
  updated expiry returned by renewal without treating that snapshot as the
  current database deadline.

## Consequences and remaining work

PostgreSQL tests cover unstarted and forged attempts, extension to the
persisted cap, repeated renewal, expired leases, and unchanged capacity.
The future worker must choose a renewal cadence and enforce its provider
handler timeout. Completion, retry, post-start lease recovery, and terminal
transitions remain separate.

See the [execution timing contract](0010-execution-timing-contract.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
