# Branching and release guide for agents

Follow [decision 0004](../../docs/decisions/delivery.md#decision-0004),
as amended by [decision 0066](../../docs/decisions/delivery.md#decision-0066).
This guide turns that decision into a procedure for repository work. Do not
assume CI, branch protection, or deployment automation already exists; inspect
the repository and hosting settings when those facts matter.

## Starting a change

1. Inspect the current branch and worktree. Preserve existing user changes.
   A task that only asks for advice or review does not need a new branch.
2. For implementation work, create a short-lived branch from the current
   integration point on `main`. If local `main` may be stale, check its
   relationship to the remote before choosing a base. Do not discard local
   commits or unrelated edits to obtain a clean base.
3. Define a capability package and its acceptance checklist before coding.
   Prefer completing several related implementation outcomes on one branch,
   including contracts, adapters, runtime integration, migrations, tests, and
   documentation where needed. Do not create a new branch for every value
   type, file, or commit;
   also do not collect unrelated features merely because they share a
   milestone. Name the branch for that outcome, for example:

   ```text
   docs/0005-wdrr-eligibility
   feat/m2-admission-schema
   feat/m5-partition-operational-controls
   fix/m3-expired-lease-race
   ```

   The `mN` component identifies the milestone when useful. Branch names do
   not reserve document IDs: another PR may merge first.

## Extending an open capability branch

Prefer completing a useful operator or application workflow before merging.
When the user wants fewer merges, extend the current unmerged branch with
related outcomes and update its acceptance checklist and eventual PR scope.
Finishing one adapter, HTTP extension, or contract/implementation/test sequence
is not by itself a reason to stop the branch or require another merge. Retain
small commits within the larger package and record each completed outcome
without presenting the broader package as complete prematurely. Rename the
branch only when useful and authorized; its original name does not limit scope.
Keep independent operational purposes separate as required by decision 0066.

## Completing a change

- A branch can contain multiple small, coherent commits that build toward its
  feature. Each commit should have one reviewable purpose, contain the tests
  and documentation needed for that purpose, and leave the branch in a
  buildable state. Keep commit size distinct from branch scope: do not stop a
  feature branch merely to keep its PR as small as one commit. Keep related
  outcomes on the same branch until its acceptance checklist is
  complete; split work that has a separate operational purpose or unrelated
  invariants.
- Before planning commits, inspect the latest comparable capability on `main`
  with `git log` and `git show --stat`. Match its review boundaries as well as
  its Conventional Commit subjects. For an HTTP capability like decisions
  0076–0078, use this sequence when those layers change:
  1. `docs(api): define ... contract` — the decision, acceptance checklist,
     documentation index, and planned active-design contract.
  2. `feat(management): expose ...` — runtime implementation, Rust HTTP and
     PostgreSQL tests, generated OpenAPI, constructor/profile checks, and
     implementation documentation/guides. Mark the contract implemented here.
  3. `test(api): verify ... workflows over HTTP` — the live fixture, generated
     collection, generator, runner, and live-validation documentation.
  4. `docs(milestone): record ... completion` — milestone progress and verified
     evidence after the package passes its checks.
  Keep a separate `docs(branching)` commit for changes to these conventions.
  Omit a layer only when it has no changes; explain a materially different split.
  Do not combine these layers into one feature commit merely because the final
  tree builds or the branch delivers one capability. Keep behavior-specific Rust
  tests with the implementation; the separate test commit is for live workflows.
- Use Conventional Commit subjects: `type(scope): imperative summary`, with
  a narrow, lowercase scope and a concise summary. For example,
  `feat(core): add typed queue identifiers`,
  `fix(claim): reject stale coordinator fences`, or
  `docs(branching): clarify commit workflow`. Use `feat`, `fix`, `docs`,
  `test`, `refactor`, or `chore` as appropriate; do not hide behavior changes
  in a documentation or refactor commit.
- Review the staged diff before committing; stage only the files or hunks for
  that commit. Run relevant checks for each code commit and record any check
  that cannot run. Do not rewrite commits already shared remotely without
  explicit authorization and coordination. Never push or force-push unless
  the user has authorized it.
- Keep milestone progress documentation in a separate `docs(milestone)`
  commit within the feature branch. Complete the cohesive feature across
  multiple small implementation commits when needed before recording its
  final milestone status.
- Keep the PR focused on the branch's capability package and acceptance checklist.
  Before calling it ready for review, check that its in-scope behavior, tests,
  documentation, and acceptance criteria are complete. Include the milestone,
  design document ID, affected invariants, and verification evidence in its
  description. State any remaining milestone or explicitly deferred criteria;
  do not present a contract-only slice as an implemented runtime capability.
- Run the relevant checks from the [verification guide](verification.md).
  Add database or failure tests when the change affects durable scheduling.
- Run relevant checks locally before merge. The Rust workflow supports manual
  dispatch for hosted verification and runs automatically on pushes to `main`,
  including merges; pull requests do not trigger it. Review any requested manual
  run before merge, and the `main` run afterward. Do not assume branch protection
  requires it until repository settings have been verified.
- Merge reviewed, passing work into `main`. Keep unfinished code safe and
  disabled by default when it is merged before a milestone is complete.
- For a numbered decision, check the IDs already on `main` before merge.
  Resolve collisions in the PR and update the index and cross-links. Preserve
  the IDs of decisions already merged; new records live in the topic collections.
- Do not create or merge a milestone-wide branch merely to collect unrelated
  features. Do not force-push `main` or rewrite published release tags.

## Releases and maintenance

When a milestone is ready for release, verify its exit criteria on the exact
`main` commit to be shipped. Tag that commit with a version such as `v0.1.0`
and promote the same artifact through environments. A tag records *what* was
released; the milestone records *why* it was considered ready.

Use `release/<version>` only when a release needs a separate stabilization or
support line. Branch from the intended release commit, limit changes to fixes
for that version, tag the final commit, and carry each fix back to `main`.
Close the release branch when that separate line is no longer needed.

For an urgent fix without a separate maintained version, use a short-lived
`fix/...` branch from `main`, review and verify it, then tag a new release.
If the fix targets an older supported release, branch from that release line
and apply the fix to `main` as well.

Do not equate a deployment environment with a Git branch. If a deployment
system requires environment gates, configure those gates around the selected
commit or tag. Record the deployed version separately from the branch name.
