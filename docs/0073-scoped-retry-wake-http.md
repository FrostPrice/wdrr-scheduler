# 0073 — Scoped retry wake over HTTP

Status: Implemented scoped retry-wake slice for Milestone 5.
Extends [0070](0070-audited-retry-wake.md) and
[0072](0072-scoped-job-management-inspection.md).

## Context

Operators can inspect a retry cycle through authenticated HTTP but must call a
job-ID-only application port to shorten its delay. Using that port after a
separate ownership lookup would leave scope enforcement outside the mutation's
writer locks. The HTTP override needs its own permission and authenticated actor.

## Decision

Add `ScopedRetryWakeCommand` and object-safe `ScopedRetryWakeRepository` in core.
The command carries `JobInspectionScope`, expected lifecycle transition version,
actor, and reason; outcomes/errors reuse the existing retry-wake contracts.
The PostgreSQL adapter discovers routing with all scope predicates, then locks
partition, queue, and job in normal writer order. The locked job lookup repeats
all scope predicates before exposing lifecycle metadata or changing readiness.
Missing and wrong-scope targets return `NotFound`, including ownership changes
while waiting for locks. Existing job-ID-only callers retain their contract.

Reuse the existing transactional wake logic, audit schema, deadline checks,
version/current-head checks, and rollback behavior. Preserve lifecycle version,
state, attempts, FIFO, WDRR credit, counters, rates, leases, held/paused gates, and
outbox. A repeated command within the same already-due retry is a no-op; a stale
version cannot affect a later retry cycle. This endpoint waives one existing
retry delay and does not authorize execution or revive terminal work.

Expose POST
`/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/retry-wake`.
Require the distinct `WakeRetry` permission on the exact route target before
reading JSON or invoking a repository. Audit actor comes only from authorization.
The body is a closed JSON object with required `expected_transition_version`
(positive canonical decimal string, at most 9223372036854775807) and `reason`.
Retain the 4 KiB limit and sanitized content-type/body/query rejections.

Success is 200 with `outcome` (`woken` or `already_ready`), UTC `ready_at`, and
`previous_ready_at` (null for a no-op). Missing/wrong-scope is 404. Refusals are
409 with stable codes: `stale_transition_version`, `not_retry_wait`,
`not_queue_head`, `cancellation_requested`, or `business_deadline_elapsed`.
Only a stale-version error includes `details.current_transition_version` as a
decimal string, including zero. Inconsistent state is 500, unavailable is 503;
authentication, forbidden access, malformed inputs, oversized bodies, and
unsupported media retain 0071's behavior. All responses remain non-cacheable.

An explicit `partition_management_router_with_job_controls` constructor accepts
`JobManagementRepositories` (scoped inspection and retry wake). Existing router
constructors expose no new mutation. The authoritative OpenAPI and local
collection cover the optional operation and inspect-then-wake flow. Applications
still provide authorization, hosting, and repository adapters.

## Acceptance checklist

- Public core port coverage; existing wake contracts remain usable.
- PostgreSQL scope checks before routing discovery and under writer locks;
  wrong scope cannot mutate or return another job's version.
- Concurrent no-op/audit behavior, lock revalidation, and existing deadline/audit
  rollback and lifecycle flow tests pass for the shared transaction path.
- Exact-target HTTP authorization before JSON/storage, optional route wiring,
  strict version/reason validation, authenticated audit actor, and sanitized
  refusal/error mappings.
- PostgreSQL-backed HTTP inspect/wake/repeat/stale flows preserve queue state,
  gates, and outbox; forbidden/wrong-scope requests produce no audit.
- OpenAPI/local collection lint and live response/flow assertions pass alongside
  relevant workspace checks. Milestone progress stays explicit and partial.

## Consequences

The supported operator workflow can inspect and shorten a retry delay within the
same authorized scope. Other job mutations, global outbox HTTP, user-rate policy
updates, metrics export, and deployment integration remain separate work.

## Implementation progress

The core port and scoped PostgreSQL adapter are implemented. Scope discovery
and locked job lookup both constrain partition/user/job identity. Regression
tests cover mixed scoped/legacy concurrent wakes, ownership/version changes
after lock waits, wrong-scope lock isolation, and audit rollback. The HTTP
route is now implemented and verified with in-process and PostgreSQL-backed
HTTP tests, including authenticated audit identity, no-op/stale/refusal behavior,
strict body validation, optional route wiring, and rollback. The live
Axum/PostgreSQL collection passed 35 requests and 151 assertions, including
OpenAPI response schemas and the inspect/wake/repeat/stale flow. No migration or
new execution authority was introduced.
