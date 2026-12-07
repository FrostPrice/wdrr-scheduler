# 0090 — Bounded admission transaction-conflict retry

Status: Implemented explicit admission integration.

## Context

The roadmap requires bounded jitter for deadlocks/serialization conflicts.
Admission currently sanitizes all SQLx errors before distinguishing a PostgreSQL
transaction abort from an unavailable connection or an uncertain commit. Live
job backoff (0089) does not supply transaction retry.

## Decision

Add an explicit PostgreSQL `TransactionRetryPolicy` with a positive total attempt
limit, validated core `RetryBackoff` ceilings and an application-owned thread-safe
`TransactionRetryJitter` source. No numeric defaults or RNG are installed. Sources
must be quick, nonblocking and nonpanicking. PostgreSQL adapters retain ownership
of operation semantics; the policy alone grants no permission to replay work.

Start with `PostgresAdmissionRepository::with_transaction_retry(pool, policy)`.
The existing `new(pool)` retains its one-attempt behavior. Preserve the original
`NewJob` identity/input and re-run the entire admission transaction from its
normal lock order and database-time checks. Preserve raw SQLx failures privately
until the outer adapter decides whether retry is allowed, then return the existing
sanitized public errors. Never expose database error text, SQL or credentials.

Only PostgreSQL database errors whose SQLSTATE is exactly `40001`
(serialization failure) or `40P01` (deadlock detected) qualify. These errors state
that the transaction aborted, including when received from commit. Drop that
transaction before sampling/waiting and start a fresh transaction. Do not retry
connection/protocol/timeouts, integrity violations, generic unavailable errors,
application policy refusals or unknown commit outcomes. The last failed attempt
returns the existing unavailable error without another sample or delay. Total
attempt count includes the first transaction; a limit of one disables retry.

Use the number of the just-failed transaction as the one-based backoff attempt.
Applications may bound the whole operation with their existing future/timeouts.
Dropping admission during backoff starts no later attempt. Successful admission
or same-input replay must allocate/charge only once; conflicting input remains a
conflict. No handler, event publisher or cache call occurs in the retry loop.

## Acceptance checklist

- [x] Private error classification preserves only the two known-abort SQLSTATEs;
  public admission error variants/codes and `new(pool)` behavior remain stable.
- [x] Configured admission retries, then commits once with exact FIFO/counters;
  same-input repeat and conflicting input retain their existing semantics.
- [x] Exhaustion and nonretryable errors leave no partial quota/sequence/job
  changes and consume no unnecessary jitter samples.
- [x] PostgreSQL tests distinguish injected SQLSTATE coverage from actual
  engine-generated serialization/deadlock coverage; do not claim network or
  unknown-commit recovery from either fixture.
- [x] Verify deadline/policy revalidation and cancellation during backoff;
  update guides, requirement inventory and separate milestone evidence.

## Consequences

This is the first adapter integration, not completion of transaction retry across
all durable writers. Decision [0091](0091-fenced-dispatch-transaction-retry.md) now
adds coordinator, preparation and claim integration;
[0092](0092-worker-handoff-transaction-retry.md) adds attempt start, decline and
renewal; [0093](0093-worker-outcome-transaction-retry.md) adds terminal completion
and live job retry. Other lifecycle, control, maintenance and publication paths
still need their own semantic audit and integration tests before adoption.
No schema or HTTP contract changes. Explicit opt-in keeps existing applications
from receiving unconfigured latency or new implicit operation attempts.
