# 0102 — Shared user-rate controls

Status: Implemented; package verification recorded in the milestone plan.

## Context

The roadmap requires shared user-rate mutation. Existing partition provisioning
supplies the initial interval, and the first start creates a shared rate row.
Claim and attempt start currently refuse an interval differing from that initial
partition setting. Merely adding a setter would strand accepted work. The same
row can govern several partitions, so a partition permission cannot authorize
changing its tenant-wide or namespace-wide policy.

## Decision

Expose independent update and inspection ports addressed by the existing typed
`UserRateKey`: provider, tenant or namespace plus effective user. Update an
existing rate row only; an absent row returns `NotFound`, without creating a
partition, queue or policy. Applications authorize the exact shared target.
Commands carry authenticated actor, reason and validated `UserRateLimit`.
This is a serialized desired-state setter, not compare-and-swap. Matching
intervals return the current snapshot without audit or version changes.

A forward migration adds a nullable last-authorized-start anchor. Bootstrap
existing anchors once from next-allowed minus the old interval. New start writers
persist the anchor with both slots and the job start marker. A narrow legacy
trigger infers it only for a slot change with unchanged interval, version and
anchor; policy updates increment the version and cannot masquerade as starts.
Replay must preserve a null anchor on a never-started row after policy changes.
Upgrade readers before enabling updates: old claim/start writers can safely
refuse changed policies but cannot guarantee progress for them.

A changed interval increments the positive policy version once and sets the next
slot to max(database time, old slot, last-start anchor + new interval). Retain
the original anchor across repeated changes; faster settings cannot pull a
committed slot forward or create catch-up credit. Refuse version/timestamp
exhaustion. Lock the exact shared row; never acquire partition locks afterward.
Starts keep partition → shared rate → queue → job lock order. Setter and start
serialize on the shared row across all participating partitions. No external
calls occur inside transactions.

Claims use the current shared interval/version when the row exists; the
partition interval supplies only the absent-row initial policy. Preserve the
legacy version-one mismatch refusal so inconsistent initial partition defaults
are detected. An explicitly updated version supersedes that default. Attempt
start requires the claim's current scope/version and uses the locked shared
interval; a changed version blocks the old unstarted claim for normal decline
and redispatch. New claims then progress with the current setting. Diagnostics
must use the same distinction. No scope conversion, partition-default update,
queue credit, FIFO, lease, capacity, lifecycle or provider-policy change occurs.

Record exact scope/user, actor/reason, old/new intervals, versions, slots and
retained anchor atomically in scheduler audit. Extend its scope constraints for
the exact shared target, preserving existing audit rows and constraints.
Inspection returns interval/version/anchor/slot in one read-only statement and
never grants execution authority. Optional known-abort retry follows 0090;
retain original command and reacquire/revalidate the row on each attempt.
Legacy `new` remains single-attempt; unknown commits are never retried.

A separate opt-in management extension must use independent exact shared-target
permissions for inspect/update, including tenant and namespace scope. Partition,
job, outbox, metrics and capacity grants imply no such authority. Authenticate
and authorize before parsing mutation bodies. Generated OpenAPI and live HTTP
workflows must cover all scopes, denial and repeated desired state.

## HTTP contract

Add separate `user_rate_inspection_router` and `user_rate_management_router`
constructors. The inspection constructor registers only the three GET routes;
management adds their three PUT routes. Corresponding OpenAPI profiles are
`UserRateInspection` and `UserRateManagement`. Applications compose them explicitly
with other routers; existing constructors retain their current capabilities.

| Shared target | GET and PUT path |
| --- | --- |
| Namespace user | `/v1/user-rates/namespaces/{namespace}/users/{effective_user}` |
| Tenant user | `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/users/{effective_user}` |
| Provider user | `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/providers/{provider}/users/{effective_user}` |

Identifiers are opaque, percent-encoded single path segments with existing typed
UTF-8 bounds. Do not use empty path segments, a sentinel tenant/provider, a
partition lookup, or caller-supplied scope fields to represent wider keys.
Operation IDs are `inspectNamespaceUserRate`, `inspectTenantUserRate`,
`inspectProviderUserRate`, and the matching `set…UserRate` names.

A new independent `UserRateAuthorizer` verifies the Bearer credential and grants
`InspectUserRate` or `SetUserRate` for a `UserRateTarget` containing the exact typed
`UserRateKey` and operation. It returns the authenticated actor. No existing
partition/job/global authorizer is consulted or provides an implicit grant.
Authorization must finish before mutation content type, JSON body, interval or
reason validation and repository calls. Invalid path identifiers cannot identify
a target and are refused before storage. Never accept actor or key overrides in
the mutation body.

PUT uses a closed `UserRateRequest` object with required `start_interval_us` and
`reason`. The interval is a canonical positive decimal string bounded by signed
PostgreSQL BIGINT and existing timestamp validation. Reason uses the bounded
sanitized `ErrorCode` contract. Bodies are limited to 4096 bytes and require JSON
content type. GET returns the existing generic `RatePolicy` shape: decimal string
interval/version and required nullable RFC3339 start anchor/next slot fields.
PUT returns `RateOutcome` with `changed` or `already_in_requested_state` and the
current policy. No payload, credential, lease token or job ownership is returned.

Both operations return 404 for an absent exact rate row. PUT never provisions it.
Use existing sanitized errors: 400 invalid input/timestamp interval, 401 missing
or invalid credential with Bearer challenge, 403 denied exact operation/key,
409 version exhaustion, 500 inconsistent adapter/stored state, and 503 unavailable
authorization/storage. PUT additionally returns 413 for oversized body and 415 for
unsupported content type. Existing method/fallback behavior and `Cache-Control:
no-store` apply. A policy read grants no execution authority and is not a commit
receipt for an uncertain prior command.

OpenAPI must be generated from the same typed DTOs/path parameters and registered
handlers. Preserve existing profiles and include both new constructor profiles in
contract checks. The collection generator must add all six operations with
independent synthetic credentials. Live fixtures must seed existing rows for each
scope, verify inspect/update/repeat and actual audit target/actor, distinguish
missing keys, reject actor spoofing and malformed/oversized input, and prove
partition/global credentials and read-only grants cannot mutate shared policy.

## Acceptance checklist

- [x] Public typed update/inspection contracts and external-consumer tests.
- [x] Replay-safe anchor migration, catalog/backfill/legacy-start tests.
- [x] Exact shared-target audit scope migration and constraint tests.
- [x] Audited setter/inspection with rollback, bounds, no-op and all scopes.
- [x] Claim/start/diagnostics integration and cross-partition contention tests.
- [x] Known-abort retry, exhaustion/drop and competing policy/start tests.
- [x] Independent opt-in HTTP permissions, DTOs, generated artifacts and Rust tests.
- [x] Live HTTP fixture and saved repeat/denial workflows.
- [x] Operations/upgrade guidance, regressions and milestone evidence.

## Consequences

This supplies per-user shared overrides after row creation; it does not change
scope or proactively configure absent users. Applications retain deployment
policy and authorization. Functional concurrency/failure checks remain required;
representative load testing stays deferred under [0094](0094-main-implementation-before-load-validation.md).

Related: [rate policy](0014-provider-rate-and-concurrency.md),
[provider updates](0065-audited-provider-rate-updates.md),
[active design](0002-wdrr-scheduler-design.md).

## Current implementation evidence

Core exposes independent object-safe update/inspection ports using `UserRateKey`;
its external-consumer test exercises provider, tenant and namespace targets.
The forward anchor migration bootstraps existing slots once, retains null anchors
after policy-only changes, and tracks legacy starts without changing policy. Its
PostgreSQL regression inspects constraint/trigger definitions, explicit and legacy
anchors, rollback and repeated raw/SQLx migration. Exact shared-target audit constraints now cover all three scopes, required changed
values and replay while retaining old audit entries. The PostgreSQL setter/inspection now preserve exact scope and anchor/slot bounds,
audit once, and expose explicit known-abort retry. Tests cover all scopes, absent
and never-started rows, timestamp/version exhaustion, concurrent setters, audit
rollback, retry exhaustion/nonretryable/legacy behavior and dropped backoff.
Claim/start and shared queue/partition diagnostics now recognize explicitly updated
versions while retaining version-one initial mismatch checks. A real two-partition
fixture blocks old claims without mutation, declines them, claims again and races
starts: exactly one shared slot is authorized with the current interval/anchor.
HTTP and final package acceptance remain pending. Upgrade readers
before enabling policy mutation in a running deployment.

The backoff race fixtures now re-read competing same/different desired state and
current version exhaustion. A real fenced attempt start commits while a policy
setter waits after an injected abort; retry retains that marker/provider/queue
state and audits the newly committed shared anchor/slot. These are bounded fixture
races, not engine deadlock-cycle or uncertain wire-commit acceptance.

The management crate now installs the three GET routes through the inspection
constructor and all six GET/PUT operations through management. Fifteen constructor
profiles are checked against their actual router registrations. Unit HTTP tests
cover exact typed keys, independent inspect/set grants, authenticated actor,
authorization before malformed/oversized body parsing, closed bodies, canonical
intervals, sanitized domain errors, read-only route exclusion and encoded identity.
The PostgreSQL HTTP scenario checks all scopes, changed/no-op state, exact audit
actor/target and absent rows without provisioning. Generated OpenAPI and base
collection requests exist. The live loopback/PostgreSQL workflow now passes 164
requests and 718 assertions, including exact shared inspect/update/repeat, grant
separation, absent/forbidden keys, actor spoofing, invalid intervals and oversized
body/media cases. Shutdown verifies exactly three authenticated exact-key audit
changes; repeats and denials contribute none.

The [operations procedure](operations/diagnose-dispatch.md#shared-user-rate-policy-updates)
now documents both constructors/profiles, exact scope paths, independent tokens,
closed desired-state requests, outcomes and reader-upgrade order. This completes
the 0102 library/HTTP package; broader main implementation and deferred deployment/
load acceptance remain tracked in the requirement inventory.
