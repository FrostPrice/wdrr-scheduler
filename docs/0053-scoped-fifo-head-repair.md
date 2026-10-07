# 0053 — Scoped FIFO head repair

Status: Accepted implementation slice.

## Context

A stale stored FIFO head can keep a user queue from progressing. The bounded
read-only reconciliation check detects this drift but does not repair it.
Changing a head without verifying the active jobs and queue count could skip
work or conceal a wider counter error.

## Decision

An application-authorized `HeadRepairCommand` identifies one partition and
effective user, an actor, a reason, and an active-job verification budget.
The PostgreSQL adapter locks the partition and queue in the established order,
then reads at most budget plus one active job sequences. A repair is permitted
only when that sample is complete and its count equals the stored queue
pending count. A count mismatch or incomplete sample returns a refusal with no
mutation. The command rechecks under locks; a prior read-only result is not
accepted as repair authority.

When only the head differs, one transaction updates it to the lowest active
sequence, clears deficit and funded-visit state, and inserts a queue-scoped
audit row with the previous and corrected sequences. A forward migration adds
those optional audit fields and constrains head-repair records to carry both
positive, distinct values. The transaction leaves jobs, pending counters,
leases, and ring position intact.
A repeated command returns `AlreadyCorrect` without another audit row. Audit
failure rolls the change back. No outbox event is emitted for this
administrative repair.

## Consequences

Operators can unblock a queue whose stored head alone drifted, while refusing
wider inconsistencies. The application must authorize the command; no
management API is bundled. Counter repair, partition/global reconciliation,
and a background runner remain separate work. Raw job state and quota changes
are not part of this command.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[bounded reconciliation](0052-bounded-queue-reconciliation.md).
