# 0109 — Library delivery scope

Status: Accepted user-directed scope clarification.

## Decision

Deliver the scheduler as a library. Standalone application hosting, deployment
assets, container/orchestrator templates, PgBouncer configuration and deployment
rehearsals are not required library deliverables or completion gates.

The user requested removal of the application-hosting work. Its 28 local commits
and pending generated workflows were removed from `feat/main-implementation`,
restoring the library tree at `215da14`. The removed hosting decision used number
0108; that number is retired rather than reused.

Preserve generic contracts, PostgreSQL adapters, runtime orchestration, optional
management/cache/telemetry interfaces, audit reporting and their existing library
tests. Applications supply hosting, process identities, credentials, pools,
provider integration and operational rollout decisions through these boundaries.
Existing library integration references remain optional examples.

Library correctness, supported feature combinations, regression coverage, API
contracts and final verification remain required. Load validation stays deferred
under [0094](0094-main-implementation-before-load-validation.md). Application
deployment, provider canary, restore and rollback acceptance are the consuming
application's responsibility, not prerequisites for completing this library.

This clarification supersedes deployment-example requirements in the
[delivery checklist](0087-main-implementation-completion.md),
[roadmap](0003-implementation-plan.md) and
[inventory](implementation-status.md). It changes no scheduling semantics.
