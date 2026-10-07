# 0052 — Bounded user-queue reconciliation

Status: Accepted implementation slice.

## Context

FIFO head and pending count are denormalized into each user-queue row. Durable
transitions maintain them transactionally, but operators need a supported way
to detect drift after an outage or a faulty transition. Existing inspection
reads the stored head; it does not compare that head or count with active jobs.
A whole-table scan in the claim path would add unbounded work to scheduling.

## Decision

The core exposes a read-only `ReconciliationRepository` that checks one named
user FIFO in one partition. The caller supplies a validated budget of 1–1000
active jobs. The PostgreSQL adapter uses one statement and one snapshot to
read the stored queue head and pending count alongside at most budget plus one
active job sequences ordered by FIFO. The existing active FIFO index serves
this lookup. No row locks, cache state, or writes are involved.

The result exposes stored and observed head sequences, stored pending count,
the number of active rows examined, and whether the count is exact. If the
extra row is observed, the count is marked incomplete; callers cannot mistake
that for a consistent queue. A head mismatch can still be reported from the
bounded sample. An absent queue returns `None`. Storage errors and invalid
persisted values return sanitized errors.

## Consequences

Operators can detect queue-local head and pending-count drift without raw SQL
or a full queue scan. A result is a snapshot observation, not a claim guard or
repair authorization. Partition and global counter verification, a bounded
multi-queue runner, and audited scoped repair commands remain separate work.
No management API or background reconciliation process is added by this slice.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[read-only inspection](0022-read-only-inspection.md).
