# 0077 — Scoped reconciliation and repair over HTTP

Status: Implemented Milestone 5 scoped diagnostics and repair slice.
Extends [0071](0071-partition-management-http-api.md) and
[0074](0074-code-generated-management-openapi.md), exposing the existing bounded
queue/partition reconciliation and audited repair adapters.

## Decision

Add a standalone read-only `partition_reconciliation_router` and explicit
`partition_reconciliation_router_with_repairs` constructor. Earlier constructors
retain their capabilities. Applications supply `ManagementAuthorizer`, read ports,
and (only for the repair constructor) queue/partition repair repositories. Each
operation has its own exact partition or partition/user permission. No global
capacity check/repair, job mutation, automatic repair, or publication authority.

- `GET /v1/partitions/{namespace}/{tenant}/{provider}/reconciliation` checks
  partition counters with `CheckPartitionConsistency` permission.
- `GET /v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/reconciliation`
  checks queue head/count with `CheckQueueConsistency` permission.
- `POST /v1/partitions/{namespace}/{tenant}/{provider}/repair-counters` requires
  `RepairPartitionCounters` and recounts partition pending/in-flight/unstarted.
- `POST /v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/repair`
  requires `RepairQueue` and repairs FIFO head/count together.

Authorization precedes query/body parsing and storage. Checks accept only `limit`
(default 100, 1–1000). Responses include stored values, observed values, budget,
completeness, nullable exact-match indicators, and overall consistency. Stored
wide counts/sequences are decimal strings; bounded observed counts are JSON
integers. Adapters examine up to limit plus one active rows: incomplete observed
counts include that lookahead and are not exact totals. Exact counter matches
are null when incomplete; queue head comparison retains the core port's meaning.
An incomplete report cannot certify consistency or authorize repair.

Repairs accept only `{ "limit": 100, "reason": "operator-request" }` with the
existing closed JSON, 4096-byte body bound, strict reason validation, and no
actor/scope/correction fields. Repositories recount after taking normal writer
locks (partition, then queue for queue repair). A report is never repair input.
Actual changes audit authenticated actor/reason and previous/corrected values
atomically. A repeat returns `already_correct` without another audit.

Success returns 200 with outcome `repaired` and previous/corrected values, or
`already_correct` with both fields null. Incomplete and over-policy counts return
409 `incomplete` or `exceeds_limits`, without mutation or audit. Missing/wrong
scope returns 404. Invalid requests return 400/413/415; denied/missing credentials
return 403/401. Storage failures and inconsistent adapter state remain sanitized
503/500. All responses retain no-store and the 401 Bearer challenge.

Queue repair preserves earned credit when its head is unchanged; a corrected
head resets credit under existing durable rules. Partition repair does not change
queue/global counters, policies, leases, job lifecycle, rates, or outbox. These
HTTP adapters do not modify the existing PostgreSQL algorithms or add migrations.

Typed DTOs/shared Utoipa registrations generate both new profiles and the full
21-operation document. Applications may compose routers after retaining one Axum
fallback. Generated artifacts and local live workflows remain checked for drift.

## Acceptance checklist

- Exact scope and separate check/repair permissions precede parsing/storage;
  previous constructors expose no new operations, including no global repair.
- Closed/bounded inputs, incomplete/null match semantics, decimal strings,
  missing scope, sanitized errors, and constructor/profile parity are tested.
- Real PostgreSQL HTTP checks exercise detect/repair/recheck/repeat, lock-wait
  recount, audit rollback, bounded refusal, policy limits, credit preservation,
  scope isolation, read-only checks, and unchanged unrelated scheduling state.
- Generated artifacts and live collection assertions cover the workflow and
  refusals. Relevant Rust checks pass; guides and separate milestone progress
  record verified behavior. Hosted CI/act results are not inferred from local tests.

## Implementation evidence

Separate read-only and repair-enabled constructors share typed Utoipa routes and
the existing exact-target authorization extractor. Core/PostgreSQL contracts and
algorithms remain unchanged. In-process tests cover all four permissions,
closed/bounded inputs, exact/null matches, wire counters, repair outcomes,
refusals, and sanitized failures. PostgreSQL HTTP tests cover scoped
check/repair/recheck/repeat, concurrent idempotence, audit rollback, credit/head
rules, budget/quota refusal, read-only observations, and recounts after lock waits.
Both new profiles match their public constructors; prior profiles remain isolated.

The real Axum/PostgreSQL collection passes 97 requests and 427 assertions,
including both scoped detect/refuse/repair/recheck/repeat sequences, separate
permissions, closed inputs, and wrong-scope isolation.
