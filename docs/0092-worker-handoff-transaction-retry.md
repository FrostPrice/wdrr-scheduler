# 0092 — Worker handoff transaction-conflict retry

Status: Implemented attempt-start, decline and renewal integration.

## Context

Admission and fenced dispatch now optionally retry known-abort SQLSTATEs through
one private loop (0090/0091). Worker attempt start, unstarted release and started
lease renewal still erase the distinction between a transaction abort and an
unknown result before an adapter can apply that policy.

## Decision

Add `with_transaction_retry(pool, policy)` to PostgreSQL attempt-start, decline
and lease-renewal repositories. Reuse the explicit total-attempt/backoff/jitter
policy and exact `40001`/`40P01` classification. Existing constructors remain
single-attempt. Preserve public core errors and all successful/stale/blocked/no-op
outcomes. Drop the failed transaction before backoff; start a fresh transaction
with the original claim/attempt, token and requested renewal duration.

- Attempt start reloads partition, shared rate key, queue, job and database time
  under normal locks. Aborted marker/rate writes contribute no attempt or slot
  charge. Only a returned committed `StartedAttempt` authorizes the handler.
  An already-started outcome is not retried or treated as a new authorization.
  Handoff/lease/deadline budgets, cancellation, holds, modes and rates are checked
  again after every delay; they are not extended by retry.
- Decline revalidates the same unstarted token and reloads current bounded credit.
  Job release, reservation release, cost refund and any truncation audit remain
  atomic and once-only. A start/cancellation/release racing backoff retains its
  normal refusal/stale outcome. The shared reaper release method keeps its typed
  boundary; the existing reaper constructor does not silently enable retry or
  replay a batch containing earlier commits.
- Renewal revalidates the same started token/attempt and uses current database
  time and stored maximum lifetime/business deadline. An aborted extension does
  not extend the lease. Current-token completion or expiry racing backoff returns
  stale; it cannot resurrect work or grant a new lifetime.

Exhaustion samples no extra jitter. Domain refusals, successful no-ops,
connection/protocol/timeouts and unknown commits do not trigger automatic retry.
Applications may bound the entire operation with an outer timeout. The runtime
handler timeout starts after authorization and does not bound database retry. Dropping a future
during backoff starts no later transaction; durable lease-safe recovery remains.
No provider call, event publication or business result is replayed by these loops.

## Acceptance checklist

- [x] Start abort/retry commits one marker, one attempt and both rate charges;
  repeat start is not another authorization. Exhaustion/legacy/nonretryable
  failures preserve the original unstarted lease and untouched rate state.
- [x] Start revalidates changed gates and expired handoff after backoff; dropped
  futures and exhausted storage errors never invoke the application handler.
- [x] Decline abort/retry releases/refunds once; exhausted writes roll back all
  fields/audit. A concurrent start or cancellation is revalidated after delay.
- [x] Renewal abort/retry stays within stored lifetime; rollback/exhaustion and
  concurrent completion/expiry preserve exact state and normal outcomes.
- [x] Run focused PostgreSQL and runtime worker/recovery/pool regressions,
  shared-loop admission coverage and workspace feature/build/doc checks.
- [x] Update guides/inventory and record verified milestone evidence separately;
  distinguish injected SQLSTATE coverage from real engine conflict drills.

## Consequences

This covers worker handoff operations. Decision
[0093](0093-worker-outcome-transaction-retry.md) adds terminal completion and live
job retry. Other lifecycle/reaper/control/publication/retention retry integrations
remain open. No schema, application handler, core port, runtime constructor or
HTTP contract changes.
