# 0076 — Global outbox HTTP diagnostics

Status: Accepted implementation contract for Milestone 5.
Builds on [0062](0062-bounded-outbox-backlog-diagnostics.md) and
[0074](0074-code-generated-management-openapi.md).

## Decision

Add an optional, composable `outbox_inspection_router` exposing only
`GET /v1/outbox/unpublished` and `GET /v1/outbox/health`. Existing partition/job
constructors expose no global routes. A separate `OutboxAuthorizer` verifies the
Bearer credential and grants each `OutboxOperation` (`ListUnpublished` or
`InspectHealth`) for the entire scheduler database. Partition/user/job access
never implies this global access. Applications supply the existing global
inspection ports and hosting. No synthetic partition represents global scope.

Authorization precedes query parsing and repository access. Reuse strict Bearer
parsing, sanitized errors, 401 challenge, and `Cache-Control: no-store`, including
fallbacks. No payload bodies, claim generations, mutation tokens, new database
writes, publication authority, or publisher-idleness guarantees are introduced.

Backlog queries accept only `limit` (default 50, 1–100), `after_created_at`, and
`after_delivery_id`. Both cursor fields must be supplied together. Timestamps
are RFC 3339, preserve UTC microseconds without rounding, and may precede the
Unix epoch. Reject unsupported timestamps, leap seconds, or sub-microsecond
precision; output UTC timestamps. Delivery IDs use existing core validation.
Responses contain body-free delivery metadata and required nullable `next_after`
with both creation time and ID. A full page supplies its last key; shorter pages
have null continuation. Since the existing bounded adapter has no lookahead, a
cursor may lead to an empty page and does not promise another delivery. Pages
have separate snapshots, and insertion/publication may change membership.

Health accepts only `limit` (default 100, 1–1000). Return the requested sample
limit, database observation time, sampled count, completeness, nullable oldest
creation time, and sampled ready/claimed/exhausted counts. Counts remain bounded
JSON integers. An empty backlog is complete with zero counts and null oldest time.
Incomplete counts describe only the oldest prefix and are never global estimates.

Use typed DTOs, shared Utoipa route registration, and a matching outbox-only
OpenAPI profile. The full generated document includes both global routes and
retains partition-only profiles. Refresh the local collection and artifact drift
checks. No new migration or durable adapter behavior is required.

## Acceptance checklist

- Global read permissions remain separate from partition/job authorization and
  each other; denied requests never parse queries or touch repositories.
- Queries are closed and bounded, cursor pairs retain microsecond precision,
  equal-time IDs order correctly, and full/short/empty pages are explicit.
- Health exposes empty, complete/incomplete, ready/claimed/exhausted samples
  without mutation, payload/claim-token leakage, or idleness claims.
- Public constructor/profile parity and sanitized failures are tested; PostgreSQL
  HTTP reads preserve durable state and work through read-only connections.
- Generated OpenAPI/collection checks and live workflow assertions pass; guides,
  active design, and separate milestone progress record verified behavior.

## Consequences

Applications explicitly choose whether cross-partition diagnostics are available
and how global credentials are issued. The HTTP boundary reuses existing bounded
read contracts while keeping scheduler correctness and publisher ownership in
PostgreSQL. Metrics, repair HTTP, replay controls, and dashboards remain open.
