# 0014 — Provider start rate and concurrency

Status: Accepted Milestone 0 policy. Superseded by: none.

The [value contract](0015-provider-limits-value-contract.md) validates
independent provider limits. The later
[attempt-start adapter](0029-fenced-attempt-start.md) implements durable
start-rate authorization. [Audited interval updates](0065-audited-provider-rate-updates.md)
now implement the conservative rate-reconfiguration rule with a persisted
last-start anchor and policy version. [Operational controls](0067-partition-operational-controls.md)
now implement versioned concurrency reconfiguration without revoking reservations;
the unchanged unstarted cap bounds the minimum accepted maximum.

## Context

A provider needs two independent limits: how often calls may start and how
many calls may overlap. Advancing a rate clock at attempt start is compatible
with a long-running call only if a separate concurrency permit remains held.
The earlier [active design](0002-wdrr-scheduler-design.md) reserved both user
and provider smooth-rate slots at claim. That conservatively limits claims,
but a delayed or lost worker can waste a slot, and claim spacing does not
necessarily describe actual call-start spacing. The accepted
[provider-flow policy](0013-work-conserving-provider-flow.md) measures starts.

## Decision

- Each `(namespace, tenant, provider)` strict partition configures a positive
  `start_rate` and a positive integer `max_in_flight` independently. The
  configured user start-rate ceiling retains its explicit cross-provider
  scope. WDRR weight controls relative selection under contention; none of
  these settings substitutes for another.
- A provider start-rate slot authorizes one **new external attempt**. After a
  fenced worker attempt-start transaction commits, the next start slot becomes
  available according to the configured smooth interval, regardless of when
  that call finishes. Provider and scoped-user rate state is authoritative in
  PostgreSQL and shared across replicas. The attempt-start transaction checks
  current mode, cancellation, deadline, lease token, and both rate scopes,
  advances both slots atomically, and records the attempt marker. Only then
  may the worker invoke the provider outside the transaction.
- A claim is a candidate lease, not an external call start. It reserves one
  provider in-flight permit and the user's FIFO head, but does **not** consume
  a start-rate slot. Claim-time rate eligibility is provisional; a worker
  must recheck it at attempt start because configuration or another provider
  sharing the user-rate scope may have changed the slot. The claim path must
  bound unstarted leases so they cannot exhaust concurrency indefinitely or
  turn a stalled worker into a permanent provider-wide blocker.
- An in-flight permit remains held from claim through the call and until the
  fenced completion, retry transition, cancellation, or safe lease recovery
  releases it exactly once. Starting a call never releases this permit.
  Conversely, completing a call does not advance or refund a start-rate slot.
  A rate slot committed just before a worker failure may be conservatively
  lost even if no network call occurred; it cannot be refunded on uncertainty.
- A new attempt needs **both** an available start slot and an available
  in-flight permit. If rate is due but concurrency is full, wait for a permit;
  completion does not create a catch-up burst. If concurrency is free but rate
  is not due, do not start early. The next eligible user can take a subsequent
  slot when a different user is held or rate-limited, subject to shared
  capacity and the strict WDRR cursor.
- Configuration changes are durable, versioned, and audited. A lower
  `max_in_flight` blocks new leases while the current reservation count is at
  or above the new limit; it does not cancel running calls or revoke valid
  leases. A lower rate applies to future start authorizations without a burst.
  On any rate update, the next authorization is no earlier than database time,
  the previously committed next slot, and the last authorized start plus the
  new interval. This conservative rule can delay the benefit of a rate
  increase, but grants no accumulated credit for downtime or old settings.
  Explicit pause/drain controls are distinct from setting either positive
  limit to zero.

For example, a synthetic provider configured for one start per second and two
in-flight calls may start a second call at the next second while the first is
still running. It cannot start a third call until a permit is released, even
if further rate slots have passed; that release permits at most the next
normally spaced start, not a backlog of missed starts.

## Handoff policy

The [bounded handoff policy](0017-unstarted-lease-handoff-proposal.md) defines
the short nonrenewable deadline, cap on unstarted claims, prompt decline when
a slot changes, and fenced release with bounded WDRR cost refund. These are
required transaction and failure-recovery semantics, not optional tuning.
Milestone 0 still must select and validate operational ranges for the cap,
timeout, and remaining-lease margin before deployment. Do not
implement the former claim-time rate-reservation wording.

## Verification and consequences

Test long and short calls, rate-limited and held users, cross-provider user
rate contention, worker death before and after the attempt marker, changing
limits with active leases, and coordinator/worker replica churn. Assert that
attempt-start records never exceed either smooth-rate ceiling, in-flight
reservations never exceed the configured maximum on new claims, releases
occur once, and missed slots do not create bursts. Measure actual provider
call-start gaps separately from database attempt-start timestamps; worker
delay or failure between commit and the network call means authorization
spacing cannot guarantee perfect network-call spacing or exactly-once
execution.

See the [architecture decisions](0001-architecture-decisions.md) and
[milestone plan](0003-implementation-plan.md).
