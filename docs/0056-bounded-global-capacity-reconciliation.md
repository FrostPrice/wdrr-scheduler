# 0056 — Bounded global capacity reconciliation

Status: Accepted implementation slice.

## Context

The singleton global capacity row tracks pending jobs across all partitions.
The existing partition check cannot detect drift in that counter.

## Decision

The core exposes a read-only global capacity reconciliation port using the
existing 1–1000 job budget. The PostgreSQL adapter reads the singleton row and
at most one more active job than the budget in one statement snapshot. A
partial index over active jobs supports the ordered global sample. Active jobs
are `pending`, `leased`, and `retry_wait`. The report compares the stored
pending count with the observed count only when the sample is complete.
An absent capacity row returns `None`. The check takes no locks and changes no
state. It cannot authorize repair; later transactions may change its result.

## Consequences

Operators can diagnose global pending-count drift with bounded job reads.
Global counter repair and a management API remain separate work.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[partition reconciliation](0055-bounded-partition-reconciliation.md).
