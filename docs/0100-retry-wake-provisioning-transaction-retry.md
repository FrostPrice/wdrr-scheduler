# 0100 — Retry-wake and provisioning transaction-conflict retry

Status: Implemented.

## Context

Decision 0099 covers provider policy setters. Conditional retry wake and
create-only partition/global provisioning remain single-attempt writers. A retry
must not silently target a later retry cycle or overwrite existing configuration.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to retry wake,
partition provisioning and global capacity provisioning. Preserve single-attempt
`new` and existing public errors/outcomes. Reuse 0090's bounded known-abort loop
for executed SQLSTATE `40001`/`40P01` only. Domain/decode/validation errors,
unknown commits, connection failures and successful no-op/refusal outcomes never
retry. Drop aborted transactions before sampling/waiting; application operation
budgets include database waits and backoff. Dropping backoff starts no later work.

Retry wake retains original job/scope, expected lifecycle version and actor/reason.
Repeat discovery and the full locked transaction. Revalidate scope, version,
retry state, current head, cancellation, unleased state and fresh database time.
Do not refresh the expected version or target another job/retry cycle. A competing
wake returns AlreadyReady; claim or later lifecycle changes retain normal stale/
refused outcomes. Preserve FIFO, credit, rates, counters, leases, attempts, mode/
hold gates and lifecycle version. Commit only readiness and one audit, with fresh
before/after times and original trusted identity. Keep both post-audit and write
business-deadline guards, including rollback on a late elapsed deadline.

Provisioning retains the original validated policy/limit and actor across full
transaction retries. Validate the actor before database work. Reattempt the
existing create-only insert/conflict check: a matching committed row returns
AlreadyPresent; a different configuration returns the existing conflict error.
No retry resets mode, counters, coordinator, queues, policy versions or usage.
Creation and its audit commit together once; aborted creations leave neither row
nor audit. A concurrent creator during backoff can win with a matching or
conflicting configuration, without the failed caller overwriting it. Global and
partition audit scopes stay distinct. No new configuration defaults or policy
update semantics are introduced.

## Acceptance checklist

- [x] Scoped/unscoped wake retries commit one readiness/audit, preserve unrelated
  state and observed version, and cover scope/version/head/cancel/deadline races.
- [x] Partition/global creation retries commit one row/audit and retain matching/
  conflicting/no-op behavior through concurrent creators and live stored state.
- [x] All three cover exact rollback on exhaustion/nonretryable/legacy/drop and
  domain refusals with no extra jitter; existing direct/shared/management and
  workspace checks plus guides/inventory record verified evidence.

## Consequences

Audited repairs extend this pattern in
[0101](0101-audited-repair-transaction-retry.md). No schema, core port,
HTTP or automatic runtime policy changes. Injected SQLSTATE fixtures are not real
engine deadlock cycles or ambiguous wire-commit proof. Load validation remains
deferred under 0094.
