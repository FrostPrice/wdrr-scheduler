# 0098 — Queue and partition mode control transaction-conflict retry

Status: Implemented.

## Context

Publication/retention retry is implemented in 0097. Audited administrative
writers still erase SQLSTATE before returning errors. Queue hold/weight and
partition pause/drain are desired-state commands: a successful aborted retry
must describe the current locked state, not the state from its failed attempt.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to queue hold,
queue weight and partition pause repositories; the latter covers both pause and
drain ports. Preserve single-attempt `new` and existing public errors/outcomes.
Reuse 0090's bounded known-abort classifier (`40001`/`40P01` only). Connection or
unknown-commit failures, domain errors and successful refusals/no-ops never retry.
Keep decode failures as nonretryable public errors even when their legacy error
variant is Unavailable; retain raw SQLSTATE only for executed SQL operations.

Each retry repeats the complete original desired-state transaction with the same
scope, actor/reason and desired hold/weight/mode. Drop the aborted transaction
before jitter/backoff. Reacquire partition then queue locks where applicable;
reload current mode, weight and maximum. Apply ordinary rules anew: pause/resume
refuses draining mode, stop-drain refuses paused mode, and weights remain bounded
by the current maximum. A competing setter can make the desired state a no-op.
No-op/missing/refused outcomes create no audit. A distinct current-state change
records actual before/after values and original actor/reason in one committed
audit. No failed attempt contributes an audit or changes scheduling membership.

Preserve FIFO/credit/funded visits, counters, rate slots, coordinator authority
and current leases. Drain continues accepted work while blocking new admission;
pause/hold retain their existing gates. No loop invokes a handler or publisher,
changes event bodies, or repeats application authorization. Dropping during
backoff starts no later transaction. Application request/operation budgets must
cover database waits and retry delays. No core port, schema or HTTP changes.

## Acceptance checklist

- [x] Hold/release and weight retry exact mutations/audit once, preserve complete
  unrelated state, and keep no-op/missing/weight-maximum behavior.
- [x] Pause/resume and drain/resume retry exact mode/audit once, retain live leases,
  and revalidate draining/paused exclusions after backoff.
- [x] All controls cover exhaustion/nonretryable/legacy/drop and competing setter
  races, including actual before/after audit and current maximum revalidation.
- [x] Existing direct controls, scheduling and authenticated management regressions,
  shared retry checks, workspace checks and guides/inventory record evidence.

## Consequences

Versioned provider controls extend this pattern in
[0099](0099-provider-policy-transaction-retry.md). Retry wake, provisioning and
repairs remain separate retry integrations. These tests do not establish real engine deadlock
cycles, ambiguous wire commits or workload acceptance. Dedicated load validation
remains deferred under 0094.
