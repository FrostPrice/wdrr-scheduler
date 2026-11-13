# 0069 — Partition operational diagnostics

Status: Accepted Milestone 5 implementation slice.

## Context

Partition controls can pause, drain, and tune capacity, but inspection cannot
page through a partition's active queues. Existing partition summaries expose
stored counts and a fence without the owner, database observation time, rate
slot, policy versions, or combined provider blockers. Operators need these
observations to investigate a slow drain without raw SQL.

## Decision

Add a read-only partition health point query and a separate bounded active-queue
page. Applications authorize access; neither port authorizes admission, claim,
attempt start, renewal, or mutation. No management HTTP router is introduced.

Health uses one statement snapshot and database observation time. It includes
the stored partition summary, coordinator owner and unowned/live/expired status,
provider start interval/next slot, and provider rate/concurrency/unstarted-cap
versions. It reports all observed partition dispatch blockers: paused mode,
zero stored pending count, full concurrency, full unstarted capacity, and a
future provider slot. Draining alone does not block existing work. Counts may
exceed a decreased concurrency maximum without being corrupt.

Coordinator state describes the persisted lease at observation time; it does
not establish the caller's authority or prevent a new coordinator acquiring it.
Health does not scan jobs or reconcile counters. No reported blockers does not
prove an eligible head exists, and zero stored counts do not certify a completed
drain. Global and per-user admission quotas, local caller caps, user rate, FIFO,
credit, and readiness still require their normal scheduling checks.

Active-queue pages select only queues with stored `pending_count > 0`, including
held queues and queues with leased or retry-wait heads. Sort by the immutable
partition-scoped ring position, with an exclusive optional cursor and a 1–100
limit. Cursors must be positive PostgreSQL integers. Fetch at most limit plus
one queue candidates before looking up their stored heads; return at most the
limit. A continuation is the last returned ring position when a lookahead queue
exists. No continuation means the end of that statement snapshot, not a global
queue count or a stable view across calls.

The additive `scheduler_inspect_active_queues` partial index covers positive
pending counts, including held queues. Scheduling retains its separate active-ring
index excluding held queues. No scheduling predicate or mutation path changes.

Return existing sanitized queue/head summaries and database observation time.
Omit payloads and mutation tokens. Missing partitions return not-found; an
existing partition with no active queues returns an empty page. Decode only
returned queues: an inconsistent lookahead queue must not invalidate an earlier
valid page. Missing or terminal heads in returned queues produce a sanitized
inconsistent-state error, preserving the existing inspection contract.

Admissions and lifecycle transitions may change active membership between
pages. Newly active queues behind the cursor can be missed until a fresh pass;
queues becoming inactive disappear. Pagination neither moves the WDRR cursor
nor claims fair scheduling order. It supports inspection, not work discovery.

## Acceptance checklist

- Separate object-safe health and queue-page ports, bounded cursor validation.
- One-statement observations, missing/empty scopes, and partition isolation.
- Combined blockers, draining, expired/unowned coordinator, decreased ceilings,
  positive policy versions, and sanitized invalid-state handling.
- Active-only ordered pages, lookahead, head metadata, and changing membership.
- Read-only transaction support without row locks or scheduling mutations.
- Sparse/dense query-plan evidence for bounded active-ring and head lookups.

## Consequences

Operators can inspect partition-wide conditions and discover its active user
queues before using existing per-queue dispatch diagnostics. Aggregate eligible
counts, oldest eligible age, metrics export, reconciliation, dashboards, and
management authentication remain separate capabilities.
