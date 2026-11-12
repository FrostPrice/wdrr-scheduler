# 0061 — Job and delivery inspection

Status: Accepted Milestone 5 adapter slice; extended by [0062](0062-bounded-outbox-backlog-diagnostics.md).

## Context

Partition and queue inspection expose stored scheduling state, but operators
cannot directly diagnose a job's lifecycle or follow its outbox deliveries
through supported read-only ports. Expiry, cancellation, and worker outcomes
already expose stable job and delivery IDs.

## Decision

Core exposes separate object-safe `JobInspectionRepository` and
`JobDeliveryInspectionRepository` ports. `PostgresInspectionRepository`
implements both alongside the existing partition and queue inspection port.
The application authorizes access before invoking these reads. They do not
use Redis, acquire row locks, write audit records, or authorize mutations.

A job point lookup returns its partition/user identity, FIFO sequence, cost,
stored state, admission/readiness/deadline timestamps, authorized-attempt count,
transition version (including zero before versioned transitions), cancellation
request, and whether its sequence matches the stored queue head. All eight
stored lifecycle states can be inspected. The head flag reports stored state,
not a verified FIFO invariant or a claim-eligibility decision.

A leased job also returns worker identity, lease and handoff expiries, optional
maximum expiry, and optional attempt-start timestamp. An expired lease remains
visible until a durable lifecycle transition releases it. The read does not
infer a terminal outcome or retry an uncertain attempt. A missing job returns
`None`. Payloads, payload references, application references, original-user
identity, and lease tokens are not returned.

Delivery history is scoped to one job and ordered by transition version through
the existing unique `(job_id, transition_version)` index. A validated 1–100 page
limit and exclusive version cursor bound returned rows. Continue after the last
returned version; a shorter page ends that statement's current result set.
Versions need not be contiguous. Empty results do not distinguish a missing job
from a job with no matching deliveries.

Delivery metadata includes stable IDs, event type, payload version, body byte
count, creation/publication timestamps, claim expiry, and database observation
time. Event bodies and claim generations are not returned. Publication state is
classified using `statement_timestamp()` for one stable cutoff per page:

- A stored publication marker takes precedence and reports `Published`.
- An unpublished live claim reports `Claimed`, including its final possible
  generation while that claimant can still acknowledge publication.
- Without a live claim, maximum generation reports `GenerationExhausted`.
- Another elapsed claim reports `ClaimExpired`; no claim reports `Pending`.

These are observations, not permission to dispatch or acknowledge. The publisher
still owns its fenced claim transaction. Invalid decoded values, malformed lease
metadata, or a zero-generation delivery with a claim expiry return sanitized
`InconsistentState`; storage failures return sanitized `Unavailable`.

Each query observes one PostgreSQL statement snapshot. Separate job and delivery
reads, and successive delivery pages, are not a shared frozen snapshot. New
deliveries and publication changes can appear between calls. Point reads use the
job primary key; history uses the existing job/version index. No migration or
index is added for this slice.

## Consequences

Applications can diagnose lifecycle and delivery progress without fetching
execution inputs or mutation tokens. The same reads work with read-only database
transactions. No authenticated management router, global backlog scan, automatic
repair, or publishing control is added. Synthetic query plans document access
paths, not production latency or contention guarantees.

Global unpublished browsing and bounded backlog health are now provided by
separate ports described in [0062](0062-bounded-outbox-backlog-diagnostics.md).

Related: [initial inspection](0022-read-only-inspection.md),
[outbox publication](0035-fenced-outbox-publication.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
