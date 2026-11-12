# 0028 — Fenced PostgreSQL claim

Status: Accepted Milestone 3 implementation slice. Superseded by: none.
Drain-mode eligibility is extended by [0067](0067-partition-operational-controls.md);
caller/stored cap comparison is amended by [0068](0068-unstarted-capacity-control.md).

## Context

The [ring preparation walk](0027-fenced-ring-preparation.md) persists a funded
visit and returns a provisional FIFO head. A separate transaction must confirm
that head still qualifies and reserve a short worker handoff under the current
coordinator fence. Claim must not mark an external attempt as started or charge
start-rate slots.

## Decision

- `ClaimRepository` accepts the partition, current coordinator owner and
  fence, prepared head, ready worker identity, a caller-generated unique lease
  token, and validated timing and handoff limits. `ClaimedJob` is returned only
  after commit. A duplicate lease token is rejected by a unique partial index.
- PostgreSQL locks the partition with `FOR UPDATE SKIP LOCKED`, then the
  existing scoped user-rate row, queue, and FIFO head in that order. It checks
  active mode, owner, fence, lease expiry, concurrency, unstarted count,
  prospective provider and user-rate deadlines, the cursor and funded visit,
  head identity, readiness, cancellation, business deadline, cost, and bounded
  WDRR credit. A missing rate row has no prior start deadline; attempt start
  will create or lock it before charging the slot.
- The transaction debits cost, saves bounded credit and cursor movement,
  increments in-flight and unstarted reservations, and stores a job lease
  owner, token, claim time, lease expiry, and nonrenewable handoff expiry. The
  job deadline caps lease expiry. New claims also store the maximum lease
  deadline for [renewal](0032-post-start-lease-renewal.md). The final writes
  recheck the job deadline and coordinator fence. Any rejection rolls back
  every earlier write.
- Claim uses database time and never updates `previous_attempts`, provider
  or user start-rate deadlines, pending counts, or the outbox. A worker must
  durably mark attempt start before any external call.

## Consequences and remaining work

The PostgreSQL integration test covers concurrent contenders, capacity and
rate rejection, duplicate tokens, stale coordinator takeover, atomic counters,
and unchanged attempt/rate state. The schema migration is replayable and
retains existing rows. Attempt start and prestart decline/refund are implemented
in later slices, as is expired unstarted handoff recovery. Post-start lease
recovery, other lifecycle outcomes, and worker execution remain
unimplemented. [Successful completion](0033-success-completion-outbox.md)
is implemented separately. The [attempt-start adapter](0029-fenced-attempt-start.md)
records the marker and rate slots. A claim alone is not an executable
workflow. The caller must hand claims only to a ready worker
and generate globally unique tokens. PostgreSQL 17 and representative load
plans remain separate verification work.

See the [active design](0002-wdrr-scheduler-design.md),
[handoff policy](0017-unstarted-lease-handoff-proposal.md), and
[milestone plan](0003-implementation-plan.md).
