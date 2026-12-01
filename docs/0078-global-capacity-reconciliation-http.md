# 0078 — Global capacity reconciliation and repair over HTTP

Status: Accepted Milestone 5 global administration contract; implementation pending.
Extends [0056](0056-bounded-global-capacity-reconciliation.md),
[0057](0057-scoped-counter-repair.md), and
[0074](0074-code-generated-management-openapi.md).

## Context

Scoped queue/partition HTTP checks and repairs cannot diagnose or correct the
singleton pending counter. Global capacity affects admission across all
partitions and requires its own explicit access boundary.

## Decision

Add `capacity_reconciliation_router` and the explicit
`capacity_reconciliation_router_with_repairs`. Applications supply a separate
`CapacityAuthorizer`, the existing global reconciliation repository, and only
for the repair constructor the existing global capacity repair repository.
`CapacityOperation::CheckGlobalCapacity` and `RepairGlobalCapacity` grant
independent access to the entire scheduler database. Partition/job and outbox
permissions never imply capacity access. Earlier constructors retain their routes.

- `GET /v1/capacity/reconciliation` accepts only `limit` (default 100, 1–1000).
- `POST /v1/capacity/repair` accepts only required `limit` (1–1000) and `reason`
  fields in closed JSON, bounded to 4096 bytes.

Authorization precedes query/body parsing and repository access. The check
returns stored pending as a decimal string, bounded observed pending as an
integer, the requested limit, completeness, a required nullable pending match,
and overall consistency. Incomplete observations include the lookahead row;
these are not exact global totals and cannot certify consistency or authorize
repair. An absent singleton returns 404.

Repair accepts no actor, scope, policy, or correction value. It supplies the
authenticated actor and validated reason/budget to the existing adapter, which
locks the singleton capacity row and recounts current active jobs. Admissions
and terminal transitions share this lock; their cross-partition lock waits are
an operational cost of this administrative command. Claim/start/retry changes
that preserve active membership may continue. The HTTP boundary changes no
schema or durable algorithm.

Actual correction returns 200 `repaired`, with decimal-string `previous` and
`corrected` values, and commits the existing global before/after audit atomically.
A repeat returns 200 `already_correct`, with both values null and no new audit.
Incomplete and over-policy counts return 409 `incomplete` or `exceeds_limits`
without mutation/audit. Missing capacity returns 404. Invalid requests return
400/413/415; missing or denied credentials return 401/403. Storage/adapter
failures remain sanitized 503/500. All responses use no-store and 401 responses
include the Bearer challenge.

Only global pending capacity and its update timestamp change. Jobs, queue and
partition counters, FIFO, WDRR credit, policy limits, leases, rate slots, and
outbox remain intact. A corrected global counter does not establish consistency
of those other scopes.

Typed DTOs and shared Utoipa routes add two constructor profiles. The full
OpenAPI contract has 23 operations and eleven profiles. Applications explicitly
compose routers while retaining one Axum fallback. Generated JSON and the local
collection remain subject to drift checks.

## Acceptance checklist

- Independent global check/repair permissions precede parsing/storage; existing
  profiles and the read-only constructor do not acquire mutation routes.
- Closed bounded input, nullable incomplete matches, lossless wide counts,
  outcomes, missing state, and sanitized failures have HTTP coverage.
- PostgreSQL HTTP workflows cover cross-partition detect/refuse/repair/recheck/
  repeat, concurrent no-ops, authenticated audit, rollback, policy refusal,
  preservation of unrelated state, and recount after a writer lock wait.
- Generated contract/profile parity and live collection checks cover the global
  workflow and access isolation. Record local verification separately from CI.

## Consequences

Applications explicitly choose global diagnostic and repair access independently
of partition and outbox capabilities. Bounded verification limits sampled rows,
but not transaction lock-wait duration. Broader observability, other policy/job
controls, dashboards, and runbooks remain separate Milestone 5 work.
