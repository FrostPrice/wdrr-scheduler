# 0004 — Branching and release strategy

Status: Accepted; branch scope amended by [0066](0066-capability-branch-scope.md).
Superseded by: none.

## Context

The scheduler is a Rust scaffold moving through implementation milestones. The
repository currently has `main` as its only long-lived branch and has no
released scheduler version to maintain. Milestones are acceptance boundaries;
each may require several independent changes. Numbered documents record design
and decision history separately from Git branches.

## Decision

- `main` is the integration branch. Keep it passing the checks appropriate to
  the implementation stage and suitable for the next controlled deployment.
- Use short-lived branches for cohesive features or implementation outcomes,
  branched from `main` and merged through pull requests. A feature branch may
  include several related changes; it need not stop after a single small
  contract, file, or commit. A milestone is tracked in the plan and PRs; it
  does not get a long-lived branch collecting unrelated features.
- Keep commits small and buildable within that branch: one coherent change per
  commit, with a Conventional Commit subject. Split unrelated outcomes into
  separate branches; review each staged diff and relevant checks before
  committing.
- Do not maintain a permanent `develop` branch at this stage. Do not create a
  permanent `release` branch solely to represent the next milestone.
- Publish a tested release by tagging the exact commit chosen from `main`.
  Promote that commit through environments with deployment gates, rather than
  relying on environment branches.
- Create a temporary `release/<version>` branch only if a distinct release
  needs stabilization while work continues on `main`, or an older supported
  version needs fixes. Fixes made there must also reach `main`. Reassess the
  branch after the release or support window ends.
- Incomplete behavior can merge only when it is safe and disabled by default,
  hidden behind an explicit configuration or feature gate, and tested for its
  disabled path. A milestone becomes complete when its documented exit
  criteria pass, not when one branch is merged.

## Consequences

Focused feature PRs expose WDRR, transaction, and failure-handling changes to
review as a coherent implementation rather than an arbitrary series of tiny
branches. Small commits keep the work inspectable throughout. `main` remains
the shared integration point and release tags identify exact artifacts. A
release branch adds coordination only when two versions need separate work.

Parallel documentation branches may choose the same next document number.
Before merging, resolve the collision by assigning the later document the
next unused ID and updating links and the documentation index. Never renumber
a document already merged to `main`.

Rust CI checks are configured for pull requests into `main` and pushes to
`main`. Branch protection, deployment environments, and release automation
remain separate implementation tasks; this record does not claim those
controls are configured.

See the [AI branching guide](../.github/agent-guides/branching.md) for the
working procedure and the [milestone plan](0003-implementation-plan.md) for
acceptance criteria.
