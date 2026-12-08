# 0093 — Worker outcome transaction-conflict retry

Status: Implemented terminal and live retry integration.

## Context

Known-abort transaction retry now covers admission, dispatch and worker handoff.
Terminal completion and live retry scheduling still erase SQLSTATE before the
adapter can apply the same explicit policy. Repeating a database transition must
never repeat an application handler or invent a result after an unknown commit.

## Decision

Add `with_transaction_retry(pool, policy)` to the PostgreSQL terminal completion
repository (including its success/failure aliases and started-cancellation port)
and live retry repository. Existing constructors remain single-attempt. Reuse
the exact known-abort `40001`/`40P01` classifier and bounded shared loop. Retain raw
SQLx errors privately through classification, then return existing sanitized
public errors and normal outcome mappings. Unknown commits, connection/protocol
failures, domain errors, stale/refused/no-op outcomes do not trigger retry.

Terminal transitions keep the original `StartedAttempt`, event body/type/version,
outbox limits and requested terminal state for every fresh transaction. Recheck
normal identity/token/attempt, FIFO/counters, cancellation and database-time rules.
Job state, FIFO, capacity, outbox and audit commit together once. Aborted writes
advance no durable lifecycle version or head. Matching same-outcome repeats use
the existing stored receipt path without another event or counter release.
Success retains precedence over requested cancellation; failure may instead
return CancellationRequested; acknowledgement requires a request. The existing
cancellation acknowledgement deadline semantics are unchanged.

Live retry keeps the original started attempt, job-attempt budget and positive
retry delay. Recompute readiness from fresh database time and that same delay;
do not reuse an aborted transaction's timestamp or resample application backoff.
Revalidate token, attempt count, cancellation, lease/business deadline and FIFO.
A committed retry retains the head and pending quotas, releases in-flight once,
advances version/audit once and creates no terminal outbox event. Competing terminal
completion or expiry during backoff retains the normal refusal/stale outcome.

Drop the failed transaction before sampling/waiting. Transaction attempts include
the first and exhaustion adds no extra jitter. Application operation budgets
bound these database waits; handler_timeout does not. Dropping during backoff
starts no later transaction. These loops neither call handlers/publishers nor
rebuild event bodies or application retry delays. They do not retry an entire
runtime worker after the application has already returned a result.

## Acceptance checklist

- [x] Success, failure and requested cancellation retry commit one terminal
  version, FIFO advance, capacity release, audit and outbox; same-outcome replay
  returns the stored receipt without another transition.
- [x] Exhaustion/nonretryable/legacy/drop cases preserve all pre-operation state;
  cancellation/expiry or competing completion during backoff is revalidated.
- [x] Live retry abort/retry preserves FIFO/pending/rates and commits readiness,
  permit release and audit once; fresh database-time readiness and refusal races
  retain existing semantics.
- [x] Real runtime handlers run once even when their completion/retry transaction
  retries or exhausts; no result error authorizes a handler replay.
- [x] Run focused outcome/worker/unknown-response-loss and shared-loop regressions,
  workspace feature/build/doc checks and update guides/inventory/milestone evidence.

## Consequences

Application cancellation and per-candidate expiry now extend this pattern in
[0095](0095-application-lifecycle-transaction-retry.md). Other reapers, controls,
publication and retention remain separate integrations. No schema, core port, application handler, runtime
constructor or HTTP contract changes. Injected SQLSTATE fixtures prove driver
classification and transactional invariants, not actual network/engine-deadlock
failure or deployment acceptance.
