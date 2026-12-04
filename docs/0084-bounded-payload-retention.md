# 0084 — Bounded payload retention

Status: Implemented bounded payload-scrubbing capability.
Amends the direct payload comparison rule in [0021](0021-postgres-admission-schema.md)
for scrubbed terminal jobs. Implements the required maintenance policy in
[0083](0083-required-retention-optional-quarantine.md).

## Decision

Provide opt-in global storage maintenance through a core port, a PostgreSQL
adapter, and a stoppable runtime runner. Applications own database-wide policy,
actor/reason identity, authorization, pool sizing, hosting, and scheduling.
There is no HTTP extension or default TTL. Each data class can be disabled
(indefinite retention), or configured with a positive whole-microsecond window
up to 36,500 days. Each pass examines at most 1–100 candidates of one class.

| Data class | Age anchor and eligibility | Maintenance |
| --- | --- | --- |
| Job payload bytes/reference | Terminal transition time; succeeded/failed/expired/cancelled, no lease, no unpublished outbox intent | Store SHA-256 of original content, clear bytes/reference, retain kind/version and job metadata |
| Published outbox body | Durable published_at; no live publication claim; parent job terminal and unleased | Clear body to empty bytes with an explicit scrub timestamp; retain delivery metadata |
| Job identity, lifecycle/correlation, FIFO metadata, payload digest | Indefinite | Retain |
| Delivery identity, transition/publication metadata | Indefinite | Retain |
| Audit, queue/rate/policy state | Indefinite | Retain |

This is payload cleanup, not physical row deletion or complete personal-data
erasure. Applications needing shorter metadata retention or archival require a
separate design. External payload references are removed locally; referenced
business objects remain application owned. Database backups, WAL, replicas,
MVCC dead tuples and filesystem erasure are outside the scrub guarantee.

Terminal time is captured by a database trigger, including legacy lifecycle
writers. Existing terminal rows receive migration time conservatively rather
than an invented historical completion time. Sidelined work is excluded. A
scrubbed job cannot become active again. Published bodies cannot be scrubbed
before publication or while their parent is active/leased. Empty original
content remains distinguishable from scrubbed content through timestamps.

Admission compares unscrubbed payloads directly as before. After scrubbing,
kind/version remain exact and content is compared by SHA-256 (UTF-8 for
references). Other immutable fields and normalized deadlines remain exact.
This explicitly changes the byte-equality guarantee after retention to a
cryptographic collision-resistance assumption. Digests can disclose equality
and permit guessing of low-entropy content; they are retained sensitive metadata,
not anonymization. Job IDs remain reserved indefinitely, including after the
payload window. Identical retries return AlreadyPresent; conflicts do not
allocate sequence or quota. Older admission binaries conservatively reject
scrubbed retries; upgrade admission readers before enabling maintenance.

Retained delivery rows preserve repeated completion/cancellation/expiry results
and delivery-history inspection. No lifecycle event or counter/rate/credit update
is caused by cleanup. Each changed record receives a transactional audit with
actor/reason, job scope, class, configured window, and removed content size;
no-op or skipped records add no audit. Audit failure rolls back the whole pass.

## Bounded traversal and concurrency

Select a timestamp/ID keyset prefix before checking blockers or acquiring locks.
Return examined, scrubbed and skipped counts, removed content bytes and a
continuation hint when the prefix is full. Counts describe this pass only.
Continuation may lead to an empty page. Skipped/unpublished/locked prefixes must
not starve later candidates: follow continuation and restart from the beginning
when exhausted. New/changed membership can require another sweep.

Each pass uses one transaction and database time. Candidate rows are locked
individually with SKIP LOCKED and revalidated after locking. Cleanup takes only
the terminal job or published delivery lock and appends audit; it never acquires
partition, queue, rate, or capacity locks afterward. This narrow exception to
writer lock order changes no scheduling membership and cannot create a lock
cycle with ordinary lifecycle writers. An indexed unpublished-intent probe
protects job payloads. Supported lifecycle writers never append new transitions
to terminal jobs. No external I/O occurs inside maintenance transactions.

The runtime alternates enabled classes, retaining independent in-memory cursors.
It delays between every bounded pass, including full passes. Shutdown is observed
between passes and during delays. A pass timeout drops the future; an uncertain
commit is resolved safely by replay, with no claim of exact returned totals.
Restart loses cursors and safely starts another sweep. Database statement/lock
budgets and vacuum/storage impact still need deployment/load validation.

Operator guidance: [payload retention](operations/retention.md).

## Acceptance checklist

- [x] Public policy, limits, cursor, command, report and object-safe port.
- [x] Forward migration: upgrade/backfill, replay, catalog/constraint checks.
- [x] Bounded PostgreSQL passes, locked eligibility checks, atomic audit.
- [x] Admission retries/conflicts after inline/reference scrubbing.
- [x] Preserve active/leased jobs, unpublished/claimed events, FIFO, counters,
      credit, rates, history and repeated lifecycle results.
- [x] Concurrent passes, locked-prefix continuation, rollback and repeat safety.
- [x] Stoppable, delayed, timeout-bounded runtime with independent cursors.
- [x] Operator wiring/limitations and verified milestone evidence.

Physical deletion, audit pruning, metadata archival, quarantine and sharding are
outside this capability. Representative retention-under-load validation remains
part of Milestone 7; fixture results do not establish production SLOs.

Synthetic [candidate plans](../crates/wdrr-scheduler-postgres/benchmarks/retention_plans.md)
confirm timestamp/ID index bounds for deep generic-plan pages; fixture safety and
plan evidence do not replace representative maintenance load validation.

## Concurrent load validation extension

Extend this branch with a reproducible synthetic PostgreSQL comparison using the
same configured admission/cancellation/publication workload with maintenance off
and on. History size, new-job count, producer lanes, payload size and maintenance
candidate budget are explicit bounded fixture inputs. Keep the small default
profile in the ignored PostgreSQL suite; larger profiles are opt-in commands.
There are no new production defaults or scheduler semantics.

- [x] Run real admission, cancellation and outbox dispatch concurrently with
      bounded maintenance over retained history.
- [x] Compare measured operation latency distributions with an unchanged workload;
      separate setup, concurrent maintenance and final cleanup measurements.
- [x] Verify final FIFO/counters, active/leased/unpublished/live-claim protection,
      admission deduplication, stable lifecycle/delivery history and atomic audits.
- [x] Report content removed and database storage/WAL observations with explicit
      limitations; do not treat scrubbing as immediate physical space reclamation.
- [x] Record reproducible small and larger synthetic profiles and remaining
      deployment/SLO, contention, vacuum and representative-workload gaps.


The [implemented comparison and captured profiles](../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md)
exercise real adapters with small and larger synthetic loads. Their invariant
checks and numeric observations do not close representative-workload, latency
SLO, long-running vacuum/storage or deployment acceptance.

## Extended realism, contention and restart validation

Keep this extension test-only and bounded. No production policy, schema, HTTP or
repository behavior changes are selected.

- [x] Add deterministic low/high/mixed-entropy content, repeated trials with
      alternating off/on order, configurable producer pacing and a bounded
      post-cleanup observation interval for dead-tuple/autovacuum statistics.
- [x] Observe actual SQLx acquisition events separately from total operation
      latency. Report bounded PostgreSQL lock-wait sampling independently, with
      missed-sample and lower-bound limitations; verify the instrumentation using
      deliberately held pool capacity and a database row lock.
- [x] Interrupt an in-flight maintenance transaction after its content update and
      before audit, while real admission/cancellation/publication make progress.
      Verify rollback, restart with fresh cursors, and prove final convergence,
      intact delivery intent and no duplicate audit.
- [x] Capture repeated entropy profiles and a longer observation run. Document
      statistics lag, sampling overhead, shared-host variability and the absence
      of production SLO or physical-erasure conclusions.


[Extended captures and measurement boundaries](../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md#extended-validation-captures)
record repeated low/high-entropy trials, mixed-entropy settling with observed
autovacuum, calibrated acquisition/lock observations and an interrupted-task
restart. Test-only tracing collects numeric SQLx acquisition events; PostgreSQL
wait sampling reports observed lower bounds and truncation, never exact totals.
OS-process crashes, database failover, continuous deployment churn, exact per-query
wait attribution and production SLO/erase acceptance remain separate.
