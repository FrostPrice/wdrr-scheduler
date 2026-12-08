# WDRR Scheduler agent guide

This is the entry point for coding agents working in this public repository.
Read the relevant guide under [`.github/agent-guides/`](.github/agent-guides/README.md)
before changing code or design. Start with the
[ordered documentation index](docs/README.md) to find the active WDRR design,
architecture decisions, and milestone plan.

## Current state and authority

Delivery is library-only under [0109](docs/decisions/delivery.md#decision-0109).
Read the [documentation guide](docs/README.md), active design and
[implementation inventory](docs/implementation-status.md) for current behavior.
The [completion audit](docs/decisions/delivery.md#decision-0110) records functional
verification; load/performance/storage acceptance is deferred under
[0094](docs/decisions/delivery.md#decision-0094). Applications own hosting,
provider integration and production acceptance.

Use current code/tests as implementation evidence and the active design as the
intended contract. Report discrepancies in scope; do not present proposals as
implemented behavior. Archived documents are historical only. Retention is
required; quarantine and partitioned scheduling remain optional.

Follow platform and user instructions first. This file routes repository work
to the guides; keep detailed conventions and product decisions in those sources.

## Task routing

| Work | Read before changing it |
| --- | --- |
| Any Rust implementation or public API | [Implementation guide](.github/agent-guides/implementation.md), active design, current milestone |
| Crate layout or Cargo workspace changes | [Workspace evolution guide](.github/agent-guides/workspace.md), implementation guide, active design |
| PostgreSQL schema migrations | [Migration guide](.github/agent-guides/migrations.md), implementation guide, [decision 0021](docs/decisions/postgres.md#decision-0021) |
| WDRR selection, PostgreSQL state, rate, leases, workers, or lifecycle | [Correctness guide](.github/agent-guides/correctness.md), active design |
| Tests, benchmarks, load work, or local checks | [Verification guide](.github/agent-guides/verification.md), relevant behavior guide |
| Documentation or architecture decisions | Active design, architecture decisions, milestone plan, then relevant guide |
| Branches, pull requests, milestone integration, or releases | [Branching and release guide](.github/agent-guides/branching.md), [decision 0004](docs/decisions/delivery.md#decision-0004) |

## Repository rules

- Keep the core generic. Application names, provider names, identities,
  payload formats, and business outcomes belong behind explicit interfaces.
- PostgreSQL owns durable queue, WDRR, rate, quota, lease, and lifecycle state.
  L1 memory and Redis may accelerate reads or wake-ups, but cannot decide
  scheduling correctness.
- Every application replica shares the same partition and user-rate state.
  Claims require a current coordinator fence; job completion requires its
  current lease token. External provider calls occur outside transactions.
- Preserve per-user/provider FIFO, bounded deficit, admission idempotency,
  business deadlines, and transactional outbox transitions. Do not promise
  exactly once external execution.
- Implement only the milestone in scope. Optional sharding and transport
  adapters must not quietly change the strict WDRR contract.
- Use a branch for a capability package spanning related implementation outcomes,
  with an explicit acceptance checklist and multiple small,
  coherent Conventional Commits as needed. Keep each commit buildable and
  review its staged diff. Inspect the latest comparable capability commits and
  follow their contract, implementation with Rust tests, live API workflow, and
  milestone commit boundaries when those layers change. See the branching guide
  for the format and history-rewrite rules. Related outcomes may extend the
  current unmerged branch and its checklist; completing one adapter or HTTP
  extension does not require another branch or merge. Do not push without
  authorization.
- Treat this as a public repository: do not add customer names, internal host
  or service names, real traffic figures, credentials, personal data, or
  private architecture details to code, tests, examples, logs, or docs. Use
  synthetic examples and generic provider names.
- When a repository convention changes, update the relevant guide and active
  design in the same change. Record major decision changes in a new numbered
  document and update the index. Keep tool-specific instruction files as pointers.
