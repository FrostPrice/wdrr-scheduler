# 0072 — Scoped job management inspection

Status: Implemented scoped inspection slice for Milestone 5.
Extends [0061](0061-job-and-delivery-inspection.md) and
[0071](0071-partition-management-http-api.md).

## Context

The partition HTTP API can explain queue dispatch but cannot inspect an individual
job or its delivery history. Existing job-ID-only repository ports do not constrain
the lookup to the partition and effective user authorized by an HTTP route. A
lookup followed by an application-side ownership check would fetch another scope's
metadata and separate existence checks from delivery-page observations.

## Decision

Add a separate `ScopedJobInspectionRepository` core port. Its `JobInspectionScope`
contains typed partition, effective user, and job identifiers. The PostgreSQL
adapter applies all identity predicates in the read statement before decoding
metadata. Existing job-ID-only ports retain their application-authorized contract.
No migration, lifecycle mutation, audit write, or execution authority is added.

The scoped point read returns `Option<JobSummary>`. Scoped delivery reads return
`Option<JobDeliverySnapshot>`: missing jobs and identity mismatches return `None`,
while an existing job without matching deliveries returns an empty snapshot.
Each delivery page uses one PostgreSQL statement for the scope witness and bounded
outbox metadata. Limits are 1–100 with default 50 at HTTP; an exclusive positive
transition-version cursor and one lookahead determine continuation. Decode only
returned deliveries. The next cursor is the last returned version when a lookahead
exists, otherwise absent. Exact final pages do not require an empty extra request.
Each page is a fresh statement snapshot; later publication and deliveries can
change later pages. Job existence and ownership must come from the same statement.

Expose GET routes under the existing partition prefix:

- `/queues/{effective_user}/jobs/{job_id}`: lifecycle, FIFO/head and lease metadata.
- `/queues/{effective_user}/jobs/{job_id}/deliveries`: bounded delivery metadata,
  accepting `limit` and `after_transition_version` query parameters.

Add separate `InspectJob` and `InspectJobDeliveries` permissions. Authorization
receives the validated partition, user, job, and operation before repository
access. `ManagementTarget` gains `job_id: Option<JobId>`; existing partition
operations pass `None`. This pre-release public struct addition requires literal
constructors to supply `job_id: None`. Existing router constructors keep their
routes and repository requirements; new `_with_jobs` constructors explicitly
opt into the scoped adapter and both routes.

The authoritative OpenAPI contract extends 0071's non-cacheable JSON, sanitized
errors, UTC timestamps, and decimal strings for 64-bit values. Job transition
version may be zero; delivery versions and cursors are positive. Delivery payload
version remains a 16-bit integer. Wrong scope and absent jobs both return 404;
known empty history returns 200. Payload bodies/references, original/application
identities, lease tokens, claim generations, and publication mutation controls
remain excluded. Malformed/unknown/duplicate pagination parameters return 400.

## Acceptance checklist

- Object-safe scoped core port and public API coverage; existing ports unchanged.
- Scope predicates in both PostgreSQL statements, bounded lookahead, no row locks,
  unchanged state, read-only connection support, and sanitized corrupt metadata.
- Exact-target HTTP authorization before repository access, optional route wiring,
  missing/wrong-scope 404, bounded pagination, and exact wire values.
- OpenAPI schemas and reproducible live collection assertions for both routes,
  empty histories, scope isolation, authentication, and cursor rejection.
- Query-plan evidence for primary-key scope probes and job/version index pages;
  relevant core, PostgreSQL, management, workspace lint/check tests pass.

## Consequences

Operators can follow a job from queue diagnostics into lifecycle and delivery
observations through supported authenticated routes. PostgreSQL enforces scope
in the read, while the application owns credential and access policy. Scoped
retry-wake HTTP is now provided by [0073](0073-scoped-retry-wake-http.md). Other
job mutations, cancellation, global backlog HTTP, and metrics remain separate work.

## Implementation progress

The core port and PostgreSQL adapter are implemented. Scoped and existing job
inspection tests pass, including read-only/nonlocking behavior and corrupt
lookahead handling. PostgreSQL 17 plans confirm scoped probes and bounded
job/version continuation without a new index. Both opt-in HTTP routes are now
implemented and tested, including exact job authorization, wire precision, wrong
scope, publication states, and sanitized storage failures. The live Axum/PostgreSQL
collection now passes 25 requests and 106 assertions, including schema validation,
continuation chaining, exact final pages, empty history, and scope/auth rejections.
