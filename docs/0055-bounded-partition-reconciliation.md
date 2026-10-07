# 0055 — Bounded partition counter reconciliation

Status: Accepted implementation slice.

## Context

The [queue reconciliation check](0052-bounded-queue-reconciliation.md) compares
one FIFO's stored head and pending count with its active jobs. Partition rows
also hold pending, in-flight, and unstarted counters, but the existing check
cannot detect drift in those values. Scanning every job during a scheduling
transaction would add unbounded work to the claim path.

## Decision

The core exposes a read-only `PartitionReconciliationRepository` for one named
partition. It reuses the validated 1–1000 job budget. The PostgreSQL adapter
reads the partition row and at most one more active job than the budget in a
single statement snapshot. It counts active jobs in `pending`, `leased`, or
`retry_wait`, leased jobs for in-flight capacity, and leased jobs without an
attempt marker for unstarted capacity. The active FIFO index supplies the
ordered partition sample. The check does not lock rows or update counters.

The report returns stored and observed values for all three counters. When
the extra row is present, each comparison is unknown because the sample is
incomplete. An absent partition returns `None`. Invalid persisted values and
storage errors return sanitized errors. A complete snapshot can identify
counter drift, but a later transaction may change the state immediately.

## Consequences

Operators can diagnose one partition's counter drift through a bounded public
port. The result is not repair authorization. Global capacity reconciliation,
counter repair, a multi-partition scan, and a management API remain separate
work.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md), and
[scoped head repair](0053-scoped-fifo-head-repair.md).
