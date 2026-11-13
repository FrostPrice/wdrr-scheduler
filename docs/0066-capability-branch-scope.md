# 0066 — Capability branch scope

Status: Accepted. Amends [0004](0004-branching-and-release-strategy.md).

## Context

Small adapter branches have fragmented related operational work into too many
integration steps. Branch size should follow a useful capability rather than
the number of public types, adapters, or decision documents changed.

## Decision

Start a branch from current `main` for a capability package with an explicit
acceptance checklist. Complete several related outcomes together when they
share an operational purpose and correctness boundaries. For example, partition
operational controls can include drain/resume, concurrency changes, inspection,
migrations, and the tests that prove their interaction with existing leases.
Do not stop at the first adapter or create a branch for each checklist item.

Keep commits small, coherent, Conventional, and buildable. Record final
milestone progress separately after completing the package. Split independent
capabilities, optional optimization, or unrelated invariants into other
branches. A milestone-wide branch is appropriate only when its remaining work
forms one bounded capability package, not merely because tasks share a number.

`main`, PR review, verification, release tags, and the prohibition on pushing
without authorization retain the rules in 0004. No permanent integration branch
is added. A branch is ready when its acceptance checklist passes; a milestone
is ready only when its exit criteria pass.

## Consequences

PRs can deliver larger useful capabilities while their commits preserve review
and debugging boundaries. State the package checklist and verification evidence
in the PR; report remaining milestone work without treating it as branch scope.
