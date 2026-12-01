# 0018 — Unstarted handoff limits value contract

Status: Accepted for the Milestone 1 handoff-configuration slice.
Superseded by: none.

Amended by [0081](0081-application-timeouts-and-handler-budget.md) for
application timeout ownership and the handler-budget naming contract.

## Context

The accepted [handoff policy](0017-unstarted-lease-handoff-proposal.md)
requires a cap on unstarted claims, a short nonrenewable handoff deadline, and
enough remaining job lease time for one handler invocation and a safety margin.
The repository now has durable claims and attempt-start authorization, but no
worker or recovery path; Milestone 0 has not selected operational values.

## Decision

- `HandoffLimits` validates a positive `max_unstarted` no greater than the
  supplied provider `max_in_flight`. This is a structural configuration check;
  a later decrease in provider capacity blocks new claims until current
  reservations fall below the new limit, without revoking valid leases.
- `handoff_timeout` and `safety_margin` must be positive. Both are rounded up
  to whole microseconds and must fit a PostgreSQL `BIGINT` microsecond value.
  Rounding never grants a shorter handoff or margin than requested.
- The normalized handoff timeout plus handler execution timeout plus normalized
  safety margin must fit the initial lease duration. The requirement is rounded
  up and the available lease budget down to whole microseconds for this check,
  so storage precision cannot manufacture extra budget. Checked arithmetic
  rejects overflow. The maximum lease lifetime still begins at initial claim
  and is not extended by a failed handoff.
- No numeric defaults or maximum recommended values are embedded in the core.
  Milestone 0 must select realistic ranges and verify throughput and bounded
  interference. A future worker must still check *actual remaining* lease
  time at attempt start using PostgreSQL server time; constructing this value
  does not reserve a permit, create a lease, authorize a call, or recover one.

## Consequences and verification

This contract prevents obviously unsafe configurations at the application
boundary, including a cap greater than provider capacity or an initial lease
that cannot contain the declared handoff and request budget. It does not prove
provider-start utilization or isolation when capacity is one. Runtime tests
must race worker start with handoff expiry, verify current lease tokens,
release reservations once, and distinguish prestart refund from an uncertain
post-start attempt.

See the [execution timing contract](0010-execution-timing-contract.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).

[0068](0068-unstarted-capacity-control.md) now treats the caller cap as an upper
bound combined with the stored partition cap at claim. Timing validation remains
structural and unchanged; cap changes never rewrite existing handoff deadlines.
