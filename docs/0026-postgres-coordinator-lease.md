# 0026 — PostgreSQL partition coordinator lease

Status: Accepted Milestone 3 implementation slice. Superseded by: none.

## Context

The strict claim engine needs one current coordinator per partition. The
schema already reserves owner, expiry, and fence columns, but no operation
could acquire or renew them. A claim must later verify all three under the
partition row lock.

## Decision

- A typed `CoordinatorId` identifies an ephemeral coordinator instance.
  `CoordinatorRepository` acquires and renews a lease for a partition and
  returns the committed fence and deadline. An absent partition or a live
  competing owner returns `None`.
- PostgreSQL locks the partition row and reads server time after the lock is
  held. A live same-owner acquisition extends its deadline without changing
  the fence. Renewal requires the current owner, fence, and unexpired lease.
  The update rechecks expiry so a pause between the read and write cannot
  revive an expired lease.
- An expired lease always requires a new fence generation, even if the same
  owner ID reacquires it. Fence overflow fails explicitly. Duration must be
  positive, representable in microseconds, and an exact microsecond value.
  The adapter does not choose an operational duration.
- A successful response follows the database commit. An unavailable response
  can have an uncertain commit; the same owner may reacquire to inspect its
  current generation. A stale caller may not infer claim authority from an
  earlier successful lease response.

## Consequences and remaining work

Concurrent acquisition and takeover tests cover one live owner, renewal,
stale owner/fence rejection, same-owner expiry, and fence exhaustion. This
slice does not implement claim transactions, bounded ring traversal, or a
coordinator process. Every claim must lock and recheck owner, fence, and
expiry before changing scheduler state. Milestone 0 still needs operational
lease duration and renewal cadence.

See the [active design](0002-wdrr-scheduler-design.md),
[fence value contract](0006-fence-and-retry-contracts.md), and
[milestone plan](0003-implementation-plan.md).
