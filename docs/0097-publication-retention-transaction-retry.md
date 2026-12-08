# 0097 — Publication and retention transaction-conflict retry

Status: Implemented.

## Context

Decision 0096 completes lifecycle recovery retry integration. Outbox publication
and retention still return unavailable on known database aborts. Their retry
boundaries differ: publication includes external I/O between independent writes,
whereas a bounded retention pass commits all scrub/audit changes together.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to
PostgresOutboxDispatcher and PostgresRetentionRepository. Preserve single-attempt
`new`. Reuse 0090's exact known-abort classifier and bounded loop; sanitize public
errors after classification. Domain errors, unknown commits, connection failures
and successful no-op/refusal outcomes never trigger automatic repetition.

Outbox claim and acknowledgement are independent single-statement implicit
transactions. Retry each statement separately, never dispatch_one or the publisher.
Claim retry uses fresh database time and reselects at most one currently claimable
row using the existing ordered SKIP LOCKED query. An aborted claim advances no
generation. Only a committed claim invokes the publisher, once in that dispatch.
Transport failure preserves the normal claimed-until-expiry behavior and skips
acknowledgement. Acknowledgement retains the original delivery ID and generation,
rechecking publication and live claim expiry on every attempt. A competing claim,
publication or expiry returns LeaseLost without another publish. Exhausted ack
retry returns Unavailable after the publisher ran; it cannot undo transport
acceptance. Future normal dispatches may redeliver that stable ID after expiry.
Dropping either backoff starts no later statement; a dropped ack leaves the
committed claim for ordinary expiry/recovery. No exactly-once promise is added.

Retention retries the entire bounded transaction, preserving original class,
window, limit, cursor and actor/reason. Each attempt takes fresh database time,
rediscovers a bounded prefix and revalidates blockers under existing narrow locks.
No scheduling writer locks or external I/O are added. Failed attempts leave no
scrub, digest or audit; the returned batch/cursor/counts describe only the final
committed attempt. A fresh pass can see different eligibility/locked candidates.
An unrelated committed scrub during backoff remains intact. Never turn these
atomic-pass semantics into per-record commits. Application operation/pass budgets
must cover database waits and backoff; total work is bounded by attempts × limit.

## Acceptance checklist

- [x] Outbox claim/ack known-abort retry, exact rollback, bounded exhaustion,
  nonretryable/legacy/domain behavior, one publisher call, drop and takeover/expiry
  races retain delivery/generation fencing and at-least-once semantics.
- [x] Both retention classes preserve atomic multi-record rollback, counters/cursor,
  actor/reason and eligibility through retry, exhaustion/nonretryable/legacy/domain,
  drop and competing maintenance/locked-prefix races.
- [x] Runtime composition and existing publication/retention/shared retry
  regressions pass; guides, operations, inventory and milestone record evidence.

## Consequences

No schema, core port, HTTP or automatic runtime policy changes. Queue hold/weight and partition pause/drain extend this pattern in
[0098](0098-queue-mode-control-transaction-retry.md). Other administrative writers
remain separate retry integrations. Injected SQLSTATE tests are not
engine deadlock cycles or ambiguous network commit proof. Dedicated load execution
and representative performance/storage acceptance remain deferred under 0094.
