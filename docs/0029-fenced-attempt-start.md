# 0029 — Fenced PostgreSQL attempt start

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

The [claim transaction](0028-fenced-postgres-claim.md) creates an unstarted
lease and reserves in-flight capacity without charging rate slots. A worker
needs one durable marker that authorizes a provider call only after the
current lease, FIFO head, policy, deadline, and both rate slots have been
checked under locks. The worker and post-start recovery paths are still open;
prompt decline and expired unstarted recovery are implemented in
[decisions 0030](0030-prestart-decline.md) and
[0031](0031-unstarted-handoff-recovery.md).

## Decision

- Each new claim stores a positive request-plus-margin start budget, the
  selected user-rate scope, and its policy version. A forward migration adds
  those fields and a nullable per-lease attempt marker. Older pending rows
  remain valid; a lease lacking the new budget cannot start.
- `AttemptStartRepository::start` locks the partition, creates or locks the
  scoped user-rate row, then locks the user queue and job. It validates the
  job token and worker, stored job input, FIFO head, active mode, hold,
  cancellation, current policy version and interval, handoff deadline,
  business deadline, and remaining lease budget using PostgreSQL time. A
  changed policy or occupied slot returns a blocked result without committing
  any mutation.
- A successful transaction records `attempt_started_at`, increments
  `previous_attempts`, decrements only `unstarted`, and advances provider and
  scoped-user next-allowed timestamps from no earlier than the marker and
  post-write database time, with their configured intervals. `in_flight`
  stays reserved. It constructs `StartedAttempt` only after commit. A retry
  of the same token after a committed marker returns `AlreadyStarted` and
  cannot authorize another provider call; an uncertain commit must be
  resolved by readback or recovery.
- A blocked result leaves the unstarted lease intact for the future fenced
  decline or handoff reaper. The adapter does not call the external provider.

## Consequences and remaining work

PostgreSQL tests cover a successful marker, duplicate and forged-token
rejection, provider and shared tenant-user rate conflicts, concurrent
cross-provider starts, policy changes, pause, and rollback when a delayed
marker crosses the handoff deadline. Migration replay preserves pending
rows. Prompt decline/refund and handoff expiry recovery are implemented
separately. Post-start renewal is implemented in
[decision 0032](0032-post-start-lease-renewal.md). Successful completion is
implemented in [decision 0033](0033-success-completion-outbox.md). The worker
loop and other outcomes remain open. Until those paths exist, the repository
has an attempt-start adapter but no executable worker
workflow.

See the [active design](0002-wdrr-scheduler-design.md),
[rate policy](0014-provider-rate-and-concurrency.md),
[bounded handoff](0017-unstarted-lease-handoff-proposal.md), and
[milestone plan](0003-implementation-plan.md).
