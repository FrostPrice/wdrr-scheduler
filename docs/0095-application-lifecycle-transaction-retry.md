# 0095 — Application lifecycle transaction-conflict retry

Status: Implemented.

## Context

Decision 0093 covers worker results. Application cancellation and expiry still
return unavailable after a known transaction abort. Bounded expiry passes commit
one candidate at a time, so retrying the whole pass would repeat earlier work.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to cancellation
and expiry repositories. Keep `new` single-attempt and reuse decision 0090's
bounded known-abort classifier (`40001` and `40P01` only). Preserve existing public
errors and outcomes. Unknown commit, connection failure, domain refusal and
successful no-op outcomes never authorize an automatic repeat.

Cancellation repeats identity discovery and the complete transaction with the
original command, scope, actor/reason, event and limits. Revalidate scope under
normal writer locks on each attempt. Pending/retry/unstarted cancellation commits
one FIFO/counter release, audit and outbox intent; started work receives one
request, without releasing its lease. A start or terminal transition during
backoff must change the result through the ordinary locked rules.

Expiry retries only one candidate transaction, retaining discovered identity,
actor/reason, event and limits. Recheck identity, state and fresh database time
under normal locks. Single-job and scoped commands retain stored receipt replay;
partition and global passes keep bounded discovery and earlier candidate commits.
Do not restart discovery or the whole batch after a later candidate failure.
Discovery queries remain single-attempt. A competing cancellation/lease/expiry
is resolved by existing outcomes, without another outbox event or release.

Drop aborted transactions before sampling/waiting. Application operation budgets
bound retry waits; dropping a future during backoff starts no later transaction.
No handler, publisher or HTTP authorization is repeated inside these adapters.
No schema, core port or HTTP contract changes.

## Acceptance checklist

- [x] Cancellation tests cover pending, unstarted and started work, exact rollback,
  bounded exhaustion, nonretryable/legacy/domain errors, scoped refusals and races.
- [x] Expiry tests cover scoped/single and bounded global/partition paths, exact
  rollback, receipt replay, fresh revalidation, and earlier batch commits retained
  after a later candidate exhausts.
- [x] Cancellation/expiry and recovery regressions, all-feature checks and guides
  record verified results. Load validation remains deferred under decision 0094.

## Consequences

Lifecycle recovery extends this pattern in
[0096](0096-lifecycle-recovery-transaction-retry.md). Control, publication and
maintenance adapters remain separate integrations. Injected SQLSTATE tests establish classification and transactional
behavior, not real engine deadlock cycles or ambiguous network commits.
