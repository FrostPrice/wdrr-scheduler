# 0074 — Code-generated management OpenAPI

Status: Implemented documentation-generation migration for Milestone 5.
Amends the documentation source-of-truth convention in
[0071](0071-partition-management-http-api.md)–[0073](0073-scoped-retry-wake-http.md).

## Context

The management API currently maintains request/response schemas in handwritten
OpenAPI JSON while handlers build responses with `serde_json::Value`. Live
contract tests catch mismatches, but Rust cannot check field names or response
shapes against the separate document. Optional router constructors also need
accurate documentation of the capabilities they enable.

## Decision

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

Continue generating the local Postman collection from the artifact. Update its
OpenAPI-to-assertion conversion for 3.1 null unions and references while retaining
the currently verified workflow assertions. Keep schema/route/profile and live
HTTP verification: generation cannot prove authorization, auditing, or scheduling
correctness. Document generation commands and remove handwritten JSON as an edit
source. This migration does not change durable scheduler behavior.

## Acceptance checklist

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

## Consequences

Rust now checks serialized field names and DTO structure, and schema generation
tracks those same types. Semantic constraints, outcome/status mappings, security
policy, and conditional capabilities still need explicit metadata and tests.
Generated artifacts remain reviewable without installing a Rust documentation UI.


## Implementation progress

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
