# 0091 — Fenced dispatch transaction-conflict retry

Status: Implemented coordinator, preparation and claim integration.

## Context

Decision 0090 implements known-abort admission retries. The serialized dispatch
path also spans coordinator acquisition/renewal, bounded ring preparation and a
fenced claim transaction. These adapters currently discard SQLSTATE before a
caller can distinguish a known transaction abort from an uncertain result.

## Decision

Reuse the explicit `TransactionRetryPolicy` through additive
`with_transaction_retry(pool, policy)` constructors on PostgreSQL coordinator,
ring preparation and claim repositories. Existing `new(pool)` remains one
attempt. Share the private retry loop/classifier with admission, preserving
public error enums and their sanitized display. Retry only exact PostgreSQL
`40001` and `40P01`; never retry a domain refusal, successful blocked/stale outcome,
connection/protocol/timeout error, or unknown commit result.

Each operation repeats its entire aborted transaction with the original inputs:

- Coordinator acquisition recomputes current owner, expiry and fence under its
  row lock. Renewal retains the requested owner/fence and may return no lease
  if they expire or lose authority during backoff. Aborted writes mint no fence.
- Ring preparation retains owner/fence and visit budget, then reloads cursor,
  queues, credit and database time. A rolled-back visit adds no durable credit;
  committed progress by another writer is revalidated, never overwritten from
  a process-local snapshot. An expired fence returns the normal stale outcome.
- Claim retains candidate, ready-worker identity, globally unique lease token,
  timing and handoff bounds. This token may be reused **only inside this known-
  abort loop**, since the rejected transaction did not commit a lease. After an
  unavailable/uncertain result escapes, callers still use a fresh token for a
  new dispatch. A retry cannot prepare a replacement head or bypass a changed
  candidate, fence, mode, rate, deadline or capacity. Duplicate-token constraints
  retain the specific nonretryable public error.

Drop the aborted transaction before sampling/waiting; total attempts include the
first, and exhaustion adds no extra sample. An enclosing dispatch timeout covers
internal waits. No provider call, attempt marker or start-rate charge occurs in
these loops. Admission behavior remains unchanged by the shared implementation.

## Acceptance checklist

- [x] Shared-loop refactor preserves all admission retry behavior.
- [x] Coordinator abort/retry/exhaustion preserves exact committed fence/owner;
  renewal revalidates authority after backoff.
- [x] Preparation abort/retry/exhaustion preserves bounded credit, funded phase,
  cursor and turn; no extra durable quantum is earned by aborted visits.
- [x] Claim abort/retry/exhaustion preserves one debit/reservation/lease and the
  original token; stale authority/candidate and duplicate tokens do not retry.
- [x] Nonretryable errors and legacy construction remain one attempt; drop or
  timeout during backoff leaves only the pre-operation durable state.
- [x] Run focused PostgreSQL regressions and durable runtime dispatch/pool checks;
  document injected SQLSTATE versus engine-generated conflict evidence precisely.

## Consequences

This extends transaction retry to the dispatch authority path. Decision
[0092](0092-worker-handoff-transaction-retry.md) subsequently adds attempt start,
decline and renewal; [0093](0093-worker-outcome-transaction-retry.md) adds terminal
completion and live job retry. Other lifecycle reapers, controls, publication and
retention remain separate integrations in the requirement inventory.
No schema, core port, runtime constructor or HTTP contract changes are required.
