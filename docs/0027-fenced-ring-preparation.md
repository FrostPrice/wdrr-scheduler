# 0027 — Fenced PostgreSQL ring preparation

Status: Accepted Milestone 3 implementation slice. Superseded by: none.

## Context

The coordinator lease exists, but the database has no durable WDRR walk. The
synthetic sparse query-plan baseline showed that a global ring-position
uniqueness index could draw a candidate lookup across inactive users. A claim
also needs handoff timing, capacity reservation, rate revalidation, and a job
lease; those transitions are implemented separately in
[decision 0028](0028-fenced-postgres-claim.md).

## Decision

- `RingPreparationRepository` performs a bounded, fenced visit using a
  caller-supplied positive `NonZeroU16` scan budget. It locks the partition
  with `FOR UPDATE SKIP LOCKED`, checks owner, fence, expiry, and active mode,
  and reads PostgreSQL time after the lock. The final partition update
  rechecks the same lease, so expiry during the walk rolls back all visits.
- The persisted cursor names the next active queue to inspect. A candidate
  retains that cursor and its funded visit; a blocked or underfunded head
  clears the visit phase and advances the cursor. A wrap increments the
  partition turn. A stale cursor is skipped, and a departed queue's funded
  phase is cleared. The pure `WdrCredit` transitions own quantum and cap
  decisions.
- The scan checks the current FIFO head, deadline, ready time, cancellation,
  and existing scoped user-rate deadline before granting credit. The rate
  read and candidate are provisional; the separate claim transaction locks
  and revalidate the rate row, queue, and job before debiting cost or
  reserving capacity. `Candidate` is not a lease or call authorization.
  Exhausting the budget returns `Continue`; it never reports the partition
  idle solely because a bounded pass ended.
- Ring-position uniqueness is scoped to `(namespace, tenant, provider)` in
  a forward migration. The existing partial `scheduler_active_ring` index
  remains the active lookup path. A synthetic PostgreSQL 18.4 rerun selected
  that index for both sparse and dense candidate lookups, without filtering
  inactive rows. The old and new plans are retained for comparison.

## Consequences and remaining work

PostgreSQL tests cover bounded continuation, blocked-user isolation, persisted
credit and cursor state, stale coordinator rejection, lock contention, a
lease expiring during a visit, scoped user-rate delay, and rollback on a
missing FIFO head. No job cost is debited, provider capacity reserved, rate
slot charged, or job lease created by this preparation slice. The
[claim transaction](0028-fenced-postgres-claim.md) consumes the prepared cursor
and credit under the same fence. PostgreSQL 17 and representative workload plans
remain CI and load-profile verification work.

See the [active design](0002-wdrr-scheduler-design.md),
[pure WDRR decisions](0020-pure-wdrr-decision-engine.md),
[coordinator lease](0026-postgres-coordinator-lease.md), and
[milestone plan](0003-implementation-plan.md).
