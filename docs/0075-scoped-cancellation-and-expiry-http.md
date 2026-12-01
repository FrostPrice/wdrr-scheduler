# 0075 — Scoped cancellation and expiry over HTTP

Status: Implemented Milestone 5 lifecycle HTTP extension.
Extends [0073](0073-scoped-retry-wake-http.md) and
[0074](0074-code-generated-management-openapi.md).

## Decision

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

## Acceptance checklist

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

## Consequences

Applications explicitly opt into terminal controls and own event encoding.
The HTTP adapter preserves existing lifecycle rules and gains an authoritative
scope boundary without introducing a PostgreSQL dependency in management.

## Implementation evidence

Scoped core ports share existing transactional PostgreSQL implementations while
retaining the unscoped APIs. The lifecycle constructor enables the two new
handlers; all six generated profiles match their public constructors. Expiry
responses have non-null terminal fields; cancellation request responses explicitly
contain null delivery/version fields. Tests cover exact permissions before body
parsing, all scope predicates, scope changes/disappearance while waiting on
capacity locks, concurrent repeats, legacy writer races, lease/deadline refusal,
event/audit rollback, version exhaustion, and unavailable storage. The live
collection passes 50 requests and 218 assertions against Axum/PostgreSQL.
