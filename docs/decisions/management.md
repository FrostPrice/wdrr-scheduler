# Management HTTP contracts

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0071 — Partition management HTTP API](#decision-0071)
- [0072 — Scoped job management inspection](#decision-0072)
- [0073 — Scoped retry wake over HTTP](#decision-0073)
- [0074 — Code-generated management OpenAPI](#decision-0074)
- [0075 — Scoped cancellation and expiry over HTTP](#decision-0075)
- [0076 — Global outbox HTTP diagnostics](#decision-0076)
- [0077 — Scoped reconciliation and repair over HTTP](#decision-0077)
- [0078 — Global capacity reconciliation and repair over HTTP](#decision-0078)

- [0113 — Management display alias setters](#decision-0113)
- [0114 — Rust management verification](#decision-0114)

<a id="decision-0071"></a>
## 0071 — Partition management HTTP API

Status: Implemented initial partition API slice for Milestone 5.
Extends [0023](delivery.md#decision-0023) with an optional HTTP boundary.

<a id="decision-0071-context"></a>
### Context

Core ports and PostgreSQL adapters now implement partition inspection and audited
controls. Applications still need their own HTTP translation and authorization
wiring. Adding HTTP/JSON dependencies to core or PostgreSQL would mix transport
and durable scheduling responsibilities.

<a id="decision-0071-decision"></a>
### Decision

Add `wdrr-scheduler-management` as a fourth workspace member, depending on core
and Axum/Serde. PostgreSQL is only a development dependency for end-to-end tests;
applications inject the existing repository ports. Core, PostgreSQL, and runtime
do not depend on management. This crate exports a composable router, not a
production listener, identity provider, deployment image, or default credentials.

As amended by [0074](#decision-0074), typed Rust DTOs
and shared Utoipa/Axum registrations are authoritative.
`crates/wdrr-scheduler-management/openapi.json` is their generated contract snapshot.
[0114](#decision-0114) defines the current workflow verification. The original
Postman collection and results below are historical.
The initial scope is partition health, active queues, queue dispatch diagnostics,
and pause, drain, queue hold/weight, provider interval/concurrency, and unstarted
capacity setters. All routes are under
`/v1/partitions/{namespace}/{tenant}/{provider}`. Job/global mutations, admission,
provider execution, recovery, publisher controls, and global partition listing
remain outside this package.

Every implemented operation requires exactly one nonempty Bearer authorization
header. An application-supplied async authorizer receives the opaque credential,
validated partition, optional effective user, and specific operation. It returns
an authenticated `ActorId` or unauthenticated/forbidden/unavailable. There is no
allow-all default or implicit grant from read access to mutation access. Validate
and authorize the route before parsing a mutation body or calling a repository.
Mutation actors come only from authorization; unknown JSON fields (including an
actor or alternate target) are rejected. Missing/invalid credentials fail closed.
Applications own credential verification, tenant/user access policy, TLS,
connection limits, and request timeouts when embedding the router.

Requests use bounded JSON objects (maximum 4 KiB), required reason codes, validated
positive limits, and existing domain constructors. Unknown body/query fields,
invalid path IDs, invalid cursors, and malformed JSON produce sanitized errors.
Active-queue pages default to 50 and retain the domain maximum of 100. Path
segments must be percent-encoded. Durable 64-bit counts, cursors, and versions
are decimal strings in JSON; positive interval microseconds are also decimal
strings. UTC RFC3339 timestamps preserve the stored observation, including dates
before the epoch. Ordinary 32-bit capacity and weight fields are JSON integers.

Successful reads and setters return 200, including existing-state no-ops. Missing
scopes return 404; current-policy refusals/version exhaustion return 409. Invalid
input is 400, missing/invalid authentication 401, denied authorization 403,
unsupported content type 415, oversized body 413, inconsistent stored state 500,
and unavailable auth/storage 503. Error envelopes expose stable codes and only
sanitized policy details where useful. They never include SQL, raw extractor
errors, credentials, or payload bodies. All responses carry `Cache-Control:
no-store`. Unknown routes and unsupported methods return sanitized 404/405.

HTTP success means the underlying setter returned after its normal transaction;
no transport-level exactly-once promise is added. A lost response may require
inspection or retry of the desired setting. Readiness, leases, WDRR, FIFO, rate,
capacity, audit, and diagnostic completeness retain the existing port contracts.
Observations do not authorize execution or certify a completed drain.

<a id="decision-0071-acceptance-checklist"></a>
### Acceptance checklist

- Optional transport crate, required operation-scoped application authorization,
  validated targets, and no actor/target override from request bodies.
- OpenAPI request/response/error schemas and runnable local collection.
- Sanitized JSON rejections, bounded input, canonical wide integer strings,
  pagination, UTC timestamps, and non-cacheable responses.
- Each read/control route invokes its intended port with validated arguments;
  unauthenticated/denied requests invoke none.
- PostgreSQL-backed HTTP tests prove mutation audit uses the authenticated actor,
  policy conflicts preserve state, and inspection preserves diagnostic limits.
- Relevant workspace checks and local HTTP collection assertions pass.

<a id="decision-0071-consequences"></a>
### Consequences

Applications can expose the existing partition capabilities through one reusable
HTTP adapter while retaining identity and hosting policy. New transport dependencies
are isolated from non-HTTP consumers. This is the initial management API slice;
job mutations, global routes, metrics export, an executable deployment, and
production identity integration remain separate work. Scoped job/history reads
are now provided through the opt-in extension in
[0072](#decision-0072).

<a id="decision-0071-implementation-progress"></a>
### Implementation progress

The optional management crate now provides application authorization and the
three partition inspection routes and all seven audited HTTP setters in this
initial package. PostgreSQL-backed HTTP tests verify authenticated actor identity,
no-op audit behavior, policy conflicts, missing scopes, rejected bodies, and
read-only inspection. Generated OpenAPI documents this wire contract; the Rust
DTOs and registered handlers now supply its definitions under 0074.

The local collection covers all ten operations and four rejection cases. Its
57 assertions passed against the loopback Axum/PostgreSQL fixture, including
response-schema validation. See the [integration guide](../../crates/wdrr-scheduler-management/README.md)
and live API checks. Broader M5 work remained open at that point.

<a id="decision-0072"></a>
## 0072 — Scoped job management inspection

Status: Implemented scoped inspection slice for Milestone 5.
Extends [0061](operations.md#decision-0061) and
[0071](#decision-0071).

<a id="decision-0072-context"></a>
### Context

The partition HTTP API can explain queue dispatch but cannot inspect an individual
job or its delivery history. Existing job-ID-only repository ports do not constrain
the lookup to the partition and effective user authorized by an HTTP route. A
lookup followed by an application-side ownership check would fetch another scope's
metadata and separate existence checks from delivery-page observations.

<a id="decision-0072-decision"></a>
### Decision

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

<a id="decision-0072-acceptance-checklist"></a>
### Acceptance checklist

- Object-safe scoped core port and public API coverage; existing ports unchanged.
- Scope predicates in both PostgreSQL statements, bounded lookahead, no row locks,
  unchanged state, read-only connection support, and sanitized corrupt metadata.
- Exact-target HTTP authorization before repository access, optional route wiring,
  missing/wrong-scope 404, bounded pagination, and exact wire values.
- OpenAPI schemas and reproducible live collection assertions for both routes,
  empty histories, scope isolation, authentication, and cursor rejection.
- Query-plan evidence for primary-key scope probes and job/version index pages;
  relevant core, PostgreSQL, management, workspace lint/check tests pass.

<a id="decision-0072-consequences"></a>
### Consequences

Operators can follow a job from queue diagnostics into lifecycle and delivery
observations through supported authenticated routes. PostgreSQL enforces scope
in the read, while the application owns credential and access policy. Scoped
retry-wake HTTP is now provided by [0073](#decision-0073). Other
job mutations, cancellation, global backlog HTTP, and metrics remain separate work.

<a id="decision-0072-implementation-progress"></a>
### Implementation progress

The core port and PostgreSQL adapter are implemented. Scoped and existing job
inspection tests pass, including read-only/nonlocking behavior and corrupt
lookahead handling. PostgreSQL 17 plans confirm scoped probes and bounded
job/version continuation without a new index. Both opt-in HTTP routes are now
implemented and tested, including exact job authorization, wire precision, wrong
scope, publication states, and sanitized storage failures. The live Axum/PostgreSQL
collection now passes 25 requests and 106 assertions, including schema validation,
continuation chaining, exact final pages, empty history, and scope/auth rejections.

<a id="decision-0073"></a>
## 0073 — Scoped retry wake over HTTP

Status: Implemented scoped retry-wake slice for Milestone 5.
Extends [0070](operations.md#decision-0070) and
[0072](#decision-0072).

<a id="decision-0073-context"></a>
### Context

Operators can inspect a retry cycle through authenticated HTTP but must call a
job-ID-only application port to shorten its delay. Using that port after a
separate ownership lookup would leave scope enforcement outside the mutation's
writer locks. The HTTP override needs its own permission and authenticated actor.

<a id="decision-0073-decision"></a>
### Decision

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

<a id="decision-0073-acceptance-checklist"></a>
### Acceptance checklist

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

<a id="decision-0073-consequences"></a>
### Consequences

The supported operator workflow can inspect and shorten a retry delay within the
same authorized scope. Other job mutations, global outbox HTTP, user-rate policy
updates, metrics export, and deployment integration remain separate work.

<a id="decision-0073-implementation-progress"></a>
### Implementation progress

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

<a id="decision-0074"></a>
## 0074 — Code-generated management OpenAPI

Status: Implemented documentation-generation migration for Milestone 5.
Amends the documentation source-of-truth convention in
[0071](#decision-0071)–[0073](#decision-0073).

<a id="decision-0074-context"></a>
### Context

The management API currently maintains request/response schemas in handwritten
OpenAPI JSON while handlers build responses with `serde_json::Value`. Live
contract tests catch mismatches, but Rust cannot check field names or response
shapes against the separate document. Optional router constructors also need
accurate documentation of the capabilities they enable.

<a id="decision-0074-decision"></a>
### Decision

Use Utoipa and utoipa-axum inside `wdrr-scheduler-management`. Keep HTTP DTOs,
Serde wire definitions, schema constraints, endpoint metadata, and route
registration together. Core, PostgreSQL, and runtime remain independent of
these documentation dependencies. Replace production response/error JSON values
with typed serializable DTOs and enums. Preserve existing field names, status
codes, decimal-string integers, UTC timestamps, explicit nulls, strict request
parsing, authenticated actor identity, and authorization-before-body ordering.
Runtime domain validation and repository transactions remain authoritative;
schema annotations do not validate requests or grant execution authority.

Register annotated handlers with `OpenApiRouter`/`routes!`, deriving the actual
Axum routes and their documentation from the same registration. Split the
shared policy dispatcher into individually typed handlers with their existing
operation permissions. Existing public router constructors keep their signatures
and capabilities. Generate a full spec plus documentation profiles matching
partition inspection, partition management, inspection with jobs, management
with jobs, and management with job controls. Required authentication and safe
error/cache/challenge headers are described explicitly in Rust metadata.

The generated spec uses OpenAPI 3.1. Source Rust DTOs and registered handlers
become authoritative; `openapi.json` becomes a deterministic generated artifact
committed for API review and downstream tooling. Provide an export/check command
and CI drift check. Preserve the existing `OPENAPI` constant as the committed
artifact and expose generated documentation for embedding applications. Add no
production listener, default identity policy, or automatically exposed docs UI.

The implementation at this decision generated the local Postman collection
from the artifact. Its assertion conversion supported OpenAPI 3.1 null unions
and references. [0114](#decision-0114) supersedes that workflow. Keep
schema/route/profile and live HTTP verification: generation cannot prove authorization, auditing, or scheduling
correctness. Document generation commands and remove handwritten JSON as an edit
source. This migration does not change durable scheduler behavior.

<a id="decision-0074-acceptance-checklist"></a>
### Acceptance checklist

- Typed request/response/error DTOs and enums drive runtime JSON and schemas;
  existing wire and authorization/storage tests pass unchanged.
- Each enabled route uses shared Utoipa/Axum registration, preserving permissions,
  body limits, sanitized errors, and opt-in mutation boundaries.
- Full and optional-profile specs match enabled operations, required fields,
  integer strings, nullability, authentication, and response headers.
- Generated OpenAPI artifact and collection are deterministic; CI detects stale
  artifacts and generation does not depend on editing/reading the old spec.
- OpenAPI 3.1 collection conversion and all live contract assertions pass.
- Relevant Rust checks pass; Utoipa stays in management and its production graph
  excludes PostgreSQL/runtime. Milestone progress is recorded separately.

<a id="decision-0074-consequences"></a>
### Consequences

Rust now checks serialized field names and DTO structure, and schema generation
tracks those same types. Semantic constraints, outcome/status mappings, security
policy, and conditional capabilities still need explicit metadata and tests.
Generated artifacts remain reviewable without installing a Rust documentation UI.


<a id="decision-0074-implementation-progress"></a>
### Implementation progress

Management requests, responses, and errors now use typed DTOs with Serde and
Utoipa schemas. Individual policy handlers preserve their original permissions
and authorization-before-body order. Existing in-process and PostgreSQL HTTP
tests pass. Shared Utoipa/Axum registration now generates all 13 operations and
five optional profiles; route/profile, authentication/header, wire-constraint,
and determinism tests pass. The OpenAPI artifact and collection now regenerate
deterministically, with read-only CI freshness checks and snapshot parity tests.
The old schema incorrectly made queue heads non-nullable even though empty queues
return null; generated DTO metadata corrects that documentation mismatch
without changing the wire response. The live collection passes 36 requests and
156 assertions, including a new empty-queue observation. Its 3.1-to-validator
adapter preserves null/reference semantics and numeric bounds while normalizing
OpenAPI integer-format labels for the installed older Postman validator.

<a id="decision-0075"></a>
## 0075 — Scoped cancellation and expiry over HTTP

Status: Implemented Milestone 5 lifecycle HTTP extension.
Extends [0073](#decision-0073) and
[0074](#decision-0074).

<a id="decision-0075-decision"></a>
### Decision

Add an explicit lifecycle-controls constructor and documentation profile. Existing
constructors keep their capabilities. Applications supply scoped cancellation and
expiry repositories, separate application-encoded terminal events, and outbox
limits; HTTP clients cannot supply events, actors, or scope in the request body.

`POST /v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/cancel`
and the corresponding `/expire` accept only `{ "reason": "operator-request" }`.
Each requires its own exact-target permission before body parsing or storage.
Bodies retain the 4096-byte bound, closed objects, strict JSON, and sanitized
errors. These commands intentionally act on the current job, without a lifecycle
version precondition, matching existing cancellation and expiry contracts.

New scoped core ports reuse the existing outcome/error types and require all
partition/user/job predicates at discovery and in the locked job lookup. Acquire
global capacity, partition, queue, and job locks in the existing order. Changed
or missing scope returns NotFound before decoding lifecycle metadata. A separate
inspection followed by a job-ID-only mutation cannot implement this boundary.
Existing unscoped ports retain their signatures and behavior.

Cancellation returns 200 for `cancelled`, `already_cancelled`, `requested`, or
`already_requested`; terminal results include decimal-string lifecycle version
and delivery ID, while requested results contain explicit nulls. Unleased and
unstarted work terminalize immediately with FIFO/counter/outbox/audit updates.
Started work retains its lease and reservations and receives a durable audited
request. This does not stop an external call or override confirmed success.

Expiry returns 200 for `expired` or `already_expired`, including delivery ID and
version. PostgreSQL time enforces the persisted business deadline. Not-due,
leased (including expired leases), and competing terminal states return 409;
leased work requires existing lease-safe worker/recovery paths. Cancellation of
other terminal work also returns 409. Wrong-scope/absent jobs return 404.
Internal event-size/version exhaustion errors are sanitized server failures,
not client body errors. Actual transitions audit authenticated actor/reason and
commit with the outbox; repeats add no audit or event.

<a id="decision-0075-acceptance-checklist"></a>
### Acceptance checklist

- Public scoped core contracts and PostgreSQL adapters enforce identity before
  discovery and again under writer locks, with no foreign metadata disclosure.
- Races, repeats, wrong scope, lock-wait scope changes/disappearance, audit/event
  rollback, started/unstarted cancellation, and deadline/lease refusal are tested.
- New routes require separate permissions, reject spoofed/oversized/malformed
  bodies before mutation, and remain absent from earlier constructors.
- Typed Utoipa metadata, generated artifacts, profile parity, and live collection
  assertions cover success, idempotence, refusal, and denied/wrong-scope requests.
- Relevant Rust and live HTTP checks pass; documentation and a separate milestone
  commit record implementation evidence. No new recovery, replay, or bulk API.

<a id="decision-0075-consequences"></a>
### Consequences

Applications explicitly opt into terminal controls and own event encoding.
The HTTP adapter preserves existing lifecycle rules and gains an authoritative
scope boundary without introducing a PostgreSQL dependency in management.

<a id="decision-0075-implementation-evidence"></a>
### Implementation evidence

Scoped core ports share existing transactional PostgreSQL implementations while
retaining the unscoped APIs. The lifecycle constructor enables the two new
handlers; all six generated profiles match their public constructors. Expiry
responses have non-null terminal fields; cancellation request responses explicitly
contain null delivery/version fields. Tests cover exact permissions before body
parsing, all scope predicates, scope changes/disappearance while waiting on
capacity locks, concurrent repeats, legacy writer races, lease/deadline refusal,
event/audit rollback, version exhaustion, and unavailable storage. The live
collection passes 50 requests and 218 assertions against Axum/PostgreSQL.

<a id="decision-0076"></a>
## 0076 — Global outbox HTTP diagnostics

Status: Implemented Milestone 5 global diagnostics slice.
Builds on [0062](operations.md#decision-0062) and
[0074](#decision-0074).

<a id="decision-0076-decision"></a>
### Decision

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

<a id="decision-0076-acceptance-checklist"></a>
### Acceptance checklist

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

<a id="decision-0076-consequences"></a>
### Consequences

Applications explicitly choose whether cross-partition diagnostics are available
and how global credentials are issued. The HTTP boundary reuses existing bounded
read contracts while keeping scheduler correctness and publisher ownership in
PostgreSQL. Metrics, repair HTTP, replay controls, and dashboards remain open.

<a id="decision-0076-implementation-evidence"></a>
### Implementation evidence

The standalone router and matching profile share typed DTOs/Utoipa registrations.
The full document contains 17 operations; all seven profiles match public router
capabilities. In-process tests cover separate global permissions, strict Bearer
parsing, query bounds/precision, continuation hints, sample semantics, safe
fallbacks, and sanitized failures. PostgreSQL HTTP tests verify cross-partition
visibility, timestamp ties, read-only connections, complete/incomplete samples,
and unchanged durable state. No schema or durable adapter changes were needed.
Applications can merge with a partition router after resetting one Axum fallback.

The expanded live collection passes 68 HTTP requests and 297 assertions against
Axum/PostgreSQL, including cursor chaining, global permission isolation, bounded
queries, explicit health completeness, and absence of payloads/mutation tokens.

<a id="decision-0077"></a>
## 0077 — Scoped reconciliation and repair over HTTP

Status: Implemented Milestone 5 scoped diagnostics and repair slice.
Extends [0071](#decision-0071) and
[0074](#decision-0074), exposing the existing bounded
queue/partition reconciliation and audited repair adapters.

<a id="decision-0077-decision"></a>
### Decision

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

<a id="decision-0077-acceptance-checklist"></a>
### Acceptance checklist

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

<a id="decision-0077-implementation-evidence"></a>
### Implementation evidence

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

<a id="decision-0078"></a>
## 0078 — Global capacity reconciliation and repair over HTTP

Status: Implemented Milestone 5 global administration slice.
Extends [0056](operations.md#decision-0056),
[0057](operations.md#decision-0057), and
[0074](#decision-0074).

<a id="decision-0078-context"></a>
### Context

Scoped queue/partition HTTP checks and repairs cannot diagnose or correct the
singleton pending counter. Global capacity affects admission across all
partitions and requires its own explicit access boundary.

<a id="decision-0078-decision"></a>
### Decision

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

<a id="decision-0078-acceptance-checklist"></a>
### Acceptance checklist

- Independent global check/repair permissions precede parsing/storage; existing
  profiles and the read-only constructor do not acquire mutation routes.
- Closed bounded input, nullable incomplete matches, lossless wide counts,
  outcomes, missing state, and sanitized failures have HTTP coverage.
- PostgreSQL HTTP workflows cover cross-partition detect/refuse/repair/recheck/
  repeat, concurrent no-ops, authenticated audit, rollback, policy refusal,
  preservation of unrelated state, and recount after a writer lock wait.
- Generated contract/profile parity and live collection checks cover the global
  workflow and access isolation. Record local verification separately from CI.

<a id="decision-0078-consequences"></a>
### Consequences

Applications explicitly choose global diagnostic and repair access independently
of partition and outbox capabilities. Bounded verification limits sampled rows,
but not transaction lock-wait duration. Broader observability, other policy/job
controls, dashboards, and runbooks remain separate Milestone 5 work.

<a id="decision-0113"></a>
## 0113 — Management display alias setters

The partition management constructors include both alias setters alongside
the other write operations. Applications provide a `DisplayAliasRepository`
through `ManagementControls::display_alias` and grant access through their
existing management authorizer. Read-only profiles expose inspection and
alias filtering.

- `PUT /v1/partitions/{namespace}/{tenant}/{provider}/display-alias` requires
  `SetProviderDisplayAlias` for that partition.
- `PUT /v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/display-alias`
  requires `SetUserDisplayAlias` for that queue.
- Authorization precedes body parsing. Both commands require closed JSON with
  `display_alias` and `reason`. Send a string to set the alias or explicit
  `null` to clear it. The body limit is 4096 bytes.
- Desired-state repeats return success without another audit. Missing targets
  return 404. The server supplies the audit actor and stores the submitted
  reason atomically with a change.
- The operator console uses the existing command dialog and reads back the
  exact target's alias after the request. The smoke fixture uses the partition
management router.

Acceptance covers independently authorized operations, explicit clearing,
readback, no-op retries, invalid bodies, absent targets, and authenticated
audit records.

<a id="decision-0114"></a>
## 0114 — Rust management verification

Utoipa registrations and typed Rust DTOs remain the source for the generated
OpenAPI snapshot. The repository uses Rust tests to verify router profiles,
wire contracts, and live PostgreSQL-backed workflows. CI checks the OpenAPI
snapshot and runs the PostgreSQL integration suites.

The Rust suites cover the existing job, delivery, retry, lifecycle,
reconciliation, capacity, eligibility, metrics, and shared user-rate workflows.
The alias workflow tests cover matching aliases and page cursors, null fields,
authorized edits, no-op retries, clearing, and authenticated audit reasons.
Shared user-rate tests verify retained anchors and exact before/after audits
for all three scopes.

The Postman collection, generator, and local runner are retired. Historical
verification results refer to the revisions that contained those tools.
The synthetic loopback smoke server supports the operator console.
