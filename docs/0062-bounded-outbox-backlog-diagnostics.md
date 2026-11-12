# 0062 — Bounded outbox backlog diagnostics

Status: Accepted Milestone 5 adapter slice.

## Context

Per-job delivery history helps trace a known job. Operators also need to browse
unpublished work across jobs and observe backlog health without an unbounded
count or scanning payload bodies. These reads must remain separate from the
publisher's fenced claim and acknowledgement transactions.

## Decision

Core exposes `OutboxBacklogInspectionRepository` and
`OutboxHealthInspectionRepository`; the PostgreSQL inspection adapter implements
both. The application authorizes their global cross-job scope. They take no row
locks, mutate no claims, and work with read-only database transactions.

Backlog pages return the existing body-free `DeliverySummary` for unpublished
deliveries, including live claims and exhausted generations. Ordering matches
the existing partial backlog index: `(created_at, delivery_id)`. A validated
1–100 row limit and exclusive timestamp/ID cursor support continuation even if
the cursor delivery is published or removed before the next page.

Use both cursor fields from the last returned delivery without rounding. The
adapter rejects sub-microsecond or unsupported timestamps with `InvalidCursor`
instead of truncating them or panicking. It supports representable dates before
the Unix epoch. Initial and continuation statements have separate shapes so
the cursor becomes an index range bound rather than a nullable-OR filter.

Pages observe separate statement snapshots. Publication can remove rows and new
rows can appear between calls. An insertion at or before an already passed key
will not appear in that traversal. A short page describes that snapshot, not a
guarantee that future unpublished work cannot arrive. No body, lease token, or
claim generation is returned, and a page does not reserve its deliveries.

Health reads accept a validated 1–1000 delivery budget. One statement selects
the oldest unpublished prefix with at most budget plus one rows through the
existing backlog index. Windowing and aggregation operate after that limit.
The extra row only detects whether the prefix is the entire current backlog;
it is excluded from classification counts.

The result includes database observation time, sampled count, completeness,
oldest creation timestamp, and counts of sampled deliveries ready to claim,
with live claims, or with exhausted generations and no live claim. Pending
and expired reusable claims contribute to ready count. A live final-generation
claim remains claimed until it expires or is acknowledged. All classification
uses one `statement_timestamp()` cutoff, matching per-delivery observations.

An empty backlog still returns observation time, zero counts, no oldest timestamp,
and `complete = true`. Counts are exact for the sampled prefix, not estimates
of unsampled rows. When `complete = false`, a zero ready count does not establish
that the global publisher is idle. The oldest timestamp remains the oldest
unpublished delivery at that snapshot, even for an incomplete prefix.

Malformed sampled claim metadata returns sanitized `InconsistentState`; storage
failures return `Unavailable`. These observations cannot authorize publication,
acknowledgement, retries, or repair. Each read has its own statement snapshot.
No migration or new index is needed.

## Consequences

Applications can diagnose a global backlog with explicit sample limits and
continue browsing without relying on mutable row offsets. The budget bounds
logical sample size, not physical index work, lock waits, or latency. Query
plans record the synthetic access paths; workload and contention targets remain
open. No authenticated management router, global cached counter, automatic
recovery, or publisher policy change is introduced.

Related: [job and delivery inspection](0061-job-and-delivery-inspection.md),
[fenced publication](0035-fenced-outbox-publication.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
