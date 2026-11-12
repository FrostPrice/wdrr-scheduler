# 0064 — Queue dispatch diagnostic snapshots

Status: Accepted Milestone 5 adapter slice.

## Context

Queue inspection exposes a stored head and credit but does not explain how
partition capacity, shared user rates, holds, and head timing combine to block
progress. Separate reads can observe different commits. Operators need one
bounded point snapshot without running a claim or modifying WDRR state.

## Decision

Core exposes an object-safe `QueueDispatchInspectionRepository` port returning
an optional `QueueDispatchSnapshot`. The existing PostgreSQL inspection adapter
implements it in a private child module. Application import paths and crate
dependencies remain unchanged. The caller authorizes the partition/user scope.

One statement joins the named queue, its partition, stored head, and resolved
shared user-rate key. Provider scope uses the partition's tenant and provider;
tenant-global scope uses the tenant and empty provider; namespace-global scope
uses empty tenant and provider. An absent rate row has no stored rate slot and
is not created by inspection. Missing partition or queue returns `None`.

The snapshot includes the existing queue summary, database observation time,
partition mode, rate scope, configured start intervals, optional stored user
interval, next rate slots, lease reservation counts and ceilings, configured
quantum, and maximum deficit. It preserves stored deficit and funded-visit state.
No credit is added, cursor advanced, slot charged, job changed, or audit written.
The point query does not scan the FIFO to establish the queue's true pending
count or head; existing bounded reconciliation remains a separate operation.

The result accumulates observed blockers rather than selecting one priority:

- Partition inactive, queue held, or stored queue empty.
- Head leased, not yet available, past its business deadline, or carrying a
  cancellation request. An expired lease remains leased until recovery.
- Provider leased or unstarted capacity at its current ceiling.
- Provider or resolved user rate slot later than database observation time.
- A stored shared user interval different from the partition's configured
  interval, which normal claim/attempt-start policy validation would refuse.

Due `retry_wait` heads have no state-only blocker after their persisted delay;
[0063](0063-due-retry-resumption.md) corrects their scheduling path. A future
pending or retry-wait head reports `NotYetAvailable`. All temporal comparisons
use one `statement_timestamp()` cutoff in the statement snapshot.

No blockers is not a claim or execution authorization. It does not establish
coordinator authority, cursor ordering, full handoff/request budget, or that a
later writer will observe unchanged policy. Stored credit below cost is not
reported as a permanent blocker: normal WDRR visits may still fund that queue.
Quantum and funded-visit metadata explain credit without mutating it.

Missing/terminal stored heads, invalid WDRR bounds, malformed decoded values,
and invalid stored intervals return sanitized `InconsistentState`; storage
failures return `Unavailable`. The reads work in read-only transactions and
return no payload bodies, original identity, or mutation tokens. No migration
or index is added. A bounded lateral lookup keeps the head sequence inside the
existing full FIFO index condition even with a long terminal history.

## Consequences

Applications can explain multiple simultaneous conditions in one snapshot and
resolve shared rate scope correctly without separate cross-provider reads.
Separate diagnostic calls still see independent snapshots. No global eligible
queue count, readiness forecast, repair, authenticated router, policy mutation,
or new dispatch guarantee is introduced. Query plans document synthetic access
paths and do not establish production latency or contention bounds.

Related: [initial inspection](0022-read-only-inspection.md),
[provider flow](0013-work-conserving-provider-flow.md),
[rate and concurrency](0014-provider-rate-and-concurrency.md), and
[active design](0002-wdrr-scheduler-design.md).
