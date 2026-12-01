# 0049 — Audited user queue hold

Status: Accepted implementation slice.

## Context

The active design permits an operator to pause one user FIFO without removing
its jobs or charging a different quota. Ring preparation and claim already
exclude queues whose durable `held` flag is set. The repository lacked an
audited command to change that flag.

## Decision

The core exposes a transport-neutral command containing partition, effective
user, actor, and reason. The PostgreSQL adapter locks the partition and then
the queue, changes `held`, and inserts an audit row in one transaction. An
absent partition or queue returns `NotFound`; a repeated desired state returns
`AlreadyInRequestedState` without another audit row. The audit schema gains an
optional effective-user column so a queue action names its target directly.

Holding or releasing a queue does not change FIFO positions, pending quotas,
job states, deficit, or current leases. A hold prevents later claims and
attempt starts from that queue; it does not revoke an already started provider
call. Release restores ordinary eligibility under the current fence, rate,
and deadline checks. No outbox event is emitted for this administrative action.

## Consequences

Operators can pause and resume a single FIFO with a durable audit trail.
Applications still need their own authorization and management API. Job
quarantine and release at the tail remain optional enhancements. Retention and
payload cleanup are required planned work under
[0083](0083-required-retention-optional-quarantine.md).

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[fenced ring preparation](0027-fenced-ring-preparation.md).
