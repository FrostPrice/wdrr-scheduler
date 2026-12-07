# 0096 — Lifecycle recovery transaction-conflict retry

Status: Implemented.

## Context

Decision 0095 retries individual application expiry transactions without replaying
bounded passes. Lifecycle recovery has the same partial-commit boundary, but its
handoff, started-retry and terminal adapters still use single-attempt construction.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to handoff,
started-lease retry, exhausted-lease failure, insufficient-window failure, leased
deadline expiry and leased cancellation recovery. Preserve `new` as single-attempt.
Use the shared bounded known-abort classifier from 0090; raw SQL errors stay private
until classification. Domain errors, unavailable/unknown commits and successful
skips do not authorize retries.

Retry one discovered candidate transaction, never discovery or a whole pass.
Preserve original identity/token, retry policy/delay, reason, event and limits.
Drop the aborted transaction before sampling/waiting. Reload authoritative state
under normal writer locks and database time. Recheck lease/handoff expiry,
attempt marker/budget, business deadline, cancellation and FIFO on every attempt.
No retry can restore a replaced token or act on a different discovered job.
Earlier candidate commits remain committed when a later candidate exhausts.
Dropping during backoff starts no later transaction. Application operation budgets
must include database waits and backoff; recovery observations retain returned
batch semantics and cannot infer earlier unreturned commits after errors.

Handoff recovery composes the existing decline transaction with expired-only
checks; aborts earn no credit refund or permit release. Started retry preserves
FIFO/pending/rates, releases one permit, and computes readiness from fresh database
time plus the original delay. Terminal recovery shares one per-candidate loop
across four reasons. It advances FIFO/version and releases pending/lease counters
with one outbox intent/audit; unstarted deadline/cancellation also release the
unstarted reservation. Revalidate reason-specific gates after backoff rather than
switching to another terminal reason inside the same operation.

## Acceptance checklist

- [x] Handoff and started retry cover known-abort success, exact rollback on
  exhaustion/nonretryable/legacy/drop, fresh readiness, token/cancellation/time
  revalidation and retained earlier batch commits.
- [x] All terminal reason constructors cover abort/retry, bounded exhaustion,
  nonretryable/legacy/domain refusal, unstarted reservation release, competing
  recovery/cancellation/token/deadline races and partial-batch retention.
- [x] Existing recovery and runtime regressions, shared retry checks, all-feature
  compilation/Clippy/docs, guides and inventory record verified acceptance.

## Consequences

No schema, core port, HTTP contract or automatic runtime policy changes. Publication and retention extend the retry pattern in
[0097](0097-publication-retention-transaction-retry.md). Controls remain separate
retry integrations. Injected SQLSTATE
fixtures are not real engine deadlock cycles or ambiguous wire commits. Dedicated
load validation remains deferred under 0094.
