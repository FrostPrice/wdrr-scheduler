# 0057 — Audited scoped counter repair

Status: Accepted implementation slice.

## Context

Bounded [partition](0055-bounded-partition-reconciliation.md) and
[global capacity](0056-bounded-global-capacity-reconciliation.md) checks expose
counter drift but cannot authorize a write. Normal admission and lifecycle
transactions rely on these counters for quotas and reservation accounting.
A correction needs a new exact count while normal writers are excluded.

## Decision

The core exposes separate partition-counter and global-capacity repair ports.
The application authorizes the actor before supplying a typed actor, reason,
scope, and existing 1–1000 job budget. Reports from earlier read-only checks
are never accepted as repair input.

Partition repair locks the named partition, then samples at most `limit + 1`
active jobs through the existing partition FIFO index. All normal writers of
partition pending and lease counters take that partition lock. An exact count
corrects pending, in-flight, and unstarted together. Pending includes jobs in
`pending`, `leased`, and `retry_wait`; in-flight includes all leased jobs, and
unstarted includes leased jobs without an attempt marker. Expired leases still
count until a lifecycle transition releases them. Repair changes no jobs,
user queues, WDRR credit, rate slots, coordinator fence, or policy values.

Global repair locks only the singleton capacity row. Admission and terminal
transitions hold that row before changing active pending membership, so the
bounded sample through the global active-job index has a stable total pending
count. Claim, attempt start, and retry can continue because their state changes
do not change active pending membership. Global repair changes only the
singleton pending count and its update timestamp.

Both ports return an explicit refusal for budget exhaustion or exact counts
above current policy limits. Missing scope returns `NotFound`. An already
correct scope returns `AlreadyCorrect` without an audit entry. A correction
and its before/after audit fields commit in one transaction; an audit failure
rolls the correction back. Serialized retries observe the current state and
produce no duplicate audit when counters remain correct. A later distinct
drift is a new correction. Invalid persisted values and storage errors return
sanitized errors.

## Consequences

Operators can repair one partition or global pending capacity without an
unbounded job scan or stale snapshot writes. The verification budget bounds
sampled jobs, but lock waits and index maintenance still depend on workload.
The global command briefly excludes admissions and terminal transitions in
all partitions, so it is an administrative operation rather than a scheduling
path. Refused counts require a separate policy or wider operational decision.
User-queue pending-counter repair, multi-scope repair, quarantine, and a
management API remain separate work. Repairing one scope does not establish
consistency in the other counters or FIFO heads.

Related: [active design](0002-wdrr-scheduler-design.md),
[milestone plan](0003-implementation-plan.md),
[head repair](0053-scoped-fifo-head-repair.md), and
[admission schema](0021-postgres-admission-schema.md).
