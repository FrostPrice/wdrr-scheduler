# 0079 — Bounded partition eligibility diagnostics and recovery guidance

Status: Implemented Milestone 5 bounded diagnostics and recovery-guidance slice.
Builds on [0064](0064-queue-dispatch-diagnostics.md),
[0069](0069-partition-operational-diagnostics.md), and
[0078](0078-global-capacity-reconciliation-http.md).

## Context

Point health and queue diagnostics cannot summarize how many active queues have
observed dispatch blockers or how old ready eligible heads are. Operators also
need a supported sequence for diagnosing saturation, failed workers, and drift.
This extends the current unmerged operations branch into one diagnose-and-recover
package, retaining small contract, implementation, live-test, and progress commits.

## Decision

Add a transport-neutral `PartitionEligibilityInspectionRepository` port and
`EligibilityLimit` (1–1000). The PostgreSQL inspection adapter observes one
partition and the oldest ring-position prefix of queues with stored positive
pending count. Limit queue candidates to budget plus one before bounded stored
head and shared-rate lookups, using the existing inspection active-queue index.
Use one statement snapshot and database observation time, without row locks or
writes. There is no cursor: incomplete samples require a larger permitted budget
or queue inspection, not summing independent snapshots into an exact total.

Classify at most the requested budget; use the additional queue only to detect
incompleteness and do not decode it. Return observation time, sampled queue count,
completeness, eligible queue count, and counts for each observed queue dispatch
blocker. Multiple blockers may count the same queue; their sum is not the number
of blocked queues. Reuse queue diagnostic validation and classification, including
all shared user-rate scopes, due retries, held queues, paused partitions, provider
capacity/rate gates, and stored-user interval mismatch. Draining permits accepted
work. Credit does not establish eligibility: a normal WDRR visit may fund it.

Eligible means no diagnostic blockers at that observation. It does not establish
coordinator authority, cursor/credit selection, remaining execution budget, actual
network start, or future eligibility. Missing/terminal sampled heads and invalid
sampled metadata return sanitized inconsistent state. An absent partition differs
from an existing empty partition (complete, zero counts, no eligible age).

Return the minimum `ready_at` among sampled eligible heads as
`oldest_eligible_ready_at`. HTTP also returns `oldest_eligible_ready_age_us`, the
nonnegative database-observation time minus this timestamp as a decimal string.
Both fields are null when no sampled eligible head exists. This measures time
since persisted readiness, not continuously eligible duration, admission age,
provider latency, or an SLO violation. Retry/wake changes may move readiness.
Incomplete counts and oldest timestamps describe only the sampled prefix; they
are never exact partition totals or the oldest eligible head in the partition.

Add a standalone opt-in `partition_eligibility_router`, requiring the existing
application `ManagementAuthorizer` and the new read port. Independent exact
partition permission `InspectEligibility` precedes parsing and storage.
`GET /v1/partitions/{namespace}/{tenant}/{provider}/eligibility` accepts only
`limit` (default 100, 1–1000). Existing constructors retain their routes and
requirements. Responses use bounded integer counts, UTC timestamps, required
nullable age fields, no-store, Bearer challenge, and sanitized 400/401/403/404/
500/503 errors. No payload, identity list, or mutation token is exposed.
Shared Utoipa routes generate a matching profile and the full API artifact.

Add operator runbooks covering saturation/blocked queues, coordinator failover
and stuck leases, lifecycle recovery, outbox backlog/provider outage, bounded
reconciliation/repair, backup restore, and graceful termination. Explain supported
HTTP commands versus application-owned runtime/hosting actions and remaining
limitations; diagnostics never authorize execution or raw active-job deletion.

## Acceptance checklist

- Typed object-safe public port/limit and single-statement bounded PostgreSQL
  adapter, with existing per-queue validation and blockers shared by both reads.
- Exact/partial/empty/missing observations, simultaneous blockers, retry/lease/
  held/paused/draining behavior, readiness age, all rate scopes, scope isolation,
  malformed sampled versus lookahead metadata, read-only/unchanged-state checks.
- Synthetic sparse/dense EXPLAIN evidence for candidate bounds and indexed stored
  head lookup; distinguish query-plan observations from production performance.
- Explicit HTTP permission before parsing/storage, constructor/profile isolation,
  closed inputs, null/age semantics, sanitized errors, and PostgreSQL HTTP tests.
- Generated OpenAPI/collection drift checks, real HTTP workflow assertions,
  actionable runbooks linked from the documentation index, and verified progress.

## Consequences

Operators get bounded aggregate diagnostics and a supported recovery workflow in
one branch. A sample is not reconciliation or a completed-drain certificate.
Unbounded global eligibility totals, metrics export, automatic repair, policy
mutation, dashboards, Redis projections, and deployment automation remain open.

## Implementation evidence

Core exports the object-safe port and bounded limit; the PostgreSQL adapter
shares point-dispatch validation and classification without changing scheduling
writes. The HTTP extension keeps independent authorization and validates adapter
sample/age consistency. Rust tests cover public composition, query bounds,
complete/partial/null age semantics, scope and authorization, all shared-rate
scopes, retries/leases/drain, corrupt sampled/lookahead heads, and read-only state
preservation. Sparse/dense PostgreSQL 17 plans with long terminal history retain
bounded active-index candidates, indexed FIFO heads, and lateral rate probes.
The operator runbooks distinguish supported transitions from application-owned
hosting, signal handling, provider reconciliation, and backup/restore work.

The real Axum/PostgreSQL collection passes 116 requests and 511 assertions,
including partial-prefix readiness age before lifecycle transitions and complete
held-queue blockers with null eligible age after repairs. Closed/duplicate/bounded
queries and global-only credentials are refused. Existing workflows remain in the
same collection; syntax/schema lint and generated-artifact checks pass locally.
