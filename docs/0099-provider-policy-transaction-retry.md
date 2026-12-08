# 0099 — Provider policy transaction-conflict retry

Status: Implemented.

## Context

Decision 0098 covers queue and mode setters. Versioned provider start-rate,
concurrency and unstarted-capacity controls still return unavailable after known
aborts. Their current-value setters must reload policy and usage before changing
one version/audit, without revoking accepted reservations or inventing rate credit.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to the three
provider policy repositories. Preserve single-attempt `new`, existing read-only
inspection and sanitized errors/outcomes. Reuse 0090's bounded known-abort loop:
only raw executed-SQL `40001`/`40P01` authorize retry. Domain/decode/validation
errors, unknown commits, connection failures and successful refusals/no-ops do not.

Repeat the original desired-value command, scope and actor/reason under the normal
partition writer lock. Drop the aborted transaction before sampling/waiting.
Reload current versions, limits, reservations and rate anchors; use fresh database
time for rate changes. A competing setter can turn the request into a no-op or a
new change with actual current before/after values. Only a committed actual change
increments that policy's version and writes its audit. Version exhaustion refuses
mutation; retries do not reset versions or reuse aborted before-state snapshots.

Rate retry retains the durable last-start anchor and sets the next slot to the
latest of fresh database time, current next slot and anchor plus desired interval.
Do not infer a new start or pull a committed slot forward. Concurrency retry keeps
the current unstarted cap as its minimum and preserves reservations above a lower
new ceiling. Unstarted-cap retry rechecks current concurrency and unstarted usage,
refusing newly over-concurrency or busy decreases. No lease, handoff, credit, FIFO,
counter, scoped-user rate, coordinator or unrelated policy version is changed.

Keep inspection single-statement/read-only. No handlers, publishers, event encoders
or application authorization run in retry. Application request/operation deadlines
bound database waits/backoff; dropping during backoff starts no later transaction.
No schema, core port or HTTP changes, defaults or implicit runtime policy.

## Acceptance checklist

- [x] Rate retries retain anchor/slot conservatism, fresh database time, one
  version/audit, no-op inspection/replay and original actor/reason.
- [x] Concurrency and unstarted retries preserve live reservations and unrelated
  state, version/audit once and revalidate current cap/concurrency/usage.
- [x] All three cover exhaustion/nonretryable/legacy/domain/drop and competing
  setters, including actual before-values and version exhaustion after backoff.
- [x] Direct rate/limit/scheduling/management and shared-loop regressions,
  all-feature checks, guides and milestone/inventory record verified evidence.

## Consequences

Retry wake and provisioning extend this pattern in
[0100](0100-retry-wake-provisioning-transaction-retry.md). Audited repairs remain
a separate retry integration. This package does not add scoped-user rate mutation
or deployment ranges. Injected
SQLSTATE fixtures are not engine deadlock cycles or ambiguous wire-commit proof.
Dedicated load execution remains deferred under 0094.
