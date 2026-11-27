# 0071 — Partition management HTTP API

Status: Implemented initial partition API slice for Milestone 5.
Extends [0023](0023-cargo-workspace-boundaries.md) with an optional HTTP boundary.

## Context

Core ports and PostgreSQL adapters now implement partition inspection and audited
controls. Applications still need their own HTTP translation and authorization
wiring. Adding HTTP/JSON dependencies to core or PostgreSQL would mix transport
and durable scheduling responsibilities.

## Decision

Add `wdrr-scheduler-management` as a fourth workspace member, depending on core
and Axum/Serde. PostgreSQL is only a development dependency for end-to-end tests;
applications inject the existing repository ports. Core, PostgreSQL, and runtime
do not depend on management. This crate exports a composable router, not a
production listener, identity provider, deployment image, or default credentials.

As amended by [0074](0074-code-generated-management-openapi.md), typed Rust DTOs
and shared Utoipa/Axum registrations are authoritative.
`crates/wdrr-scheduler-management/openapi.json` is their generated contract snapshot.
Maintain a runnable local Postman collection derived from it, with assertions for
consequential success/error behavior. Do not publish a workspace or credentials.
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

## Acceptance checklist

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

## Consequences

Applications can expose the existing partition capabilities through one reusable
HTTP adapter while retaining identity and hosting policy. New transport dependencies
are isolated from non-HTTP consumers. This is the initial management API slice;
job mutations, global routes, metrics export, an executable deployment, and
production identity integration remain separate work. Scoped job/history reads
are now provided through the opt-in extension in
[0072](0072-scoped-job-management-inspection.md).

## Implementation progress

The optional management crate now provides application authorization and the
three partition inspection routes and all seven audited HTTP setters in this
initial package. PostgreSQL-backed HTTP tests verify authenticated actor identity,
no-op audit behavior, policy conflicts, missing scopes, rejected bodies, and
read-only inspection. Generated OpenAPI documents this wire contract; the Rust
DTOs and registered handlers now supply its definitions under 0074.

The local collection covers all ten operations and four rejection cases. Its
57 assertions passed against the loopback Axum/PostgreSQL fixture, including
response-schema validation. See the [integration guide](../crates/wdrr-scheduler-management/README.md)
and [reproducible API checks](../postman/README.md). Broader M5 work remains open.
