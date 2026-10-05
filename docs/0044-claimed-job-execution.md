# 0044 — Single-claim worker execution

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

## Context

PostgreSQL already fences attempt start and lifecycle transitions, and the
core exposes an application handler. A runtime handoff must call the handler
only after the attempt-start transaction commits, then persist the returned
outcome without guessing the result of a timed-out external call.

## Decision

- `ClaimWorker::execute` accepts one already committed `ClaimedJob`. Claim
  polling, coordinator lease ownership, and worker scaling remain separate.
  The caller supplies the same `ExecutionTiming` request timeout used for
  claim and an application `JobHandler` and `WorkerDecisions` implementation.
- The worker calls fenced attempt start before invoking the handler. A stale
  or ambiguous start never invokes it. An ordinary prestart block promptly
  declines the lease. A cancellation request preserves its lease so leased
  cancellation recovery can terminalize it safely.
- The handler runs outside any PostgreSQL transaction under a Tokio request
  timeout. A timeout leaves the started lease and reservation unchanged for
  fenced recovery because the external result is uncertain.
- Applications encode success and failure events and choose a positive retry
  delay through `WorkerDecisions`; the runtime chooses no event format,
  provider transport, or numeric backoff. Success and terminal failure use
  fenced completion and transactional outbox. Retryable results use the
  fenced retry adapter when another attempt fits the policy. An exhausted
  attempt becomes terminal failure. Deadline, cancellation, stale-token, and
  repository-error outcomes retain their durable lease/recovery semantics.
- Prompt decline now rejects a lease with `cancellation_requested`, including
  a request racing with an earlier noncancellation start block. Otherwise it
  could return a nonclaimable job to `pending` with no leased cancellation
  path. The job stays leased for the cancellation reaper.

## Consequences and remaining work

One claimed job can be executed and resolved through durable adapters. A
continuous claim/worker loop, application retry jitter and event catalog,
prompt terminal acknowledgement of a completed started cancellation, and
provider-specific idempotency handling remain open. The handler may use the
stable job ID as the provider idempotency key where supported. A timed-out
call can still complete externally and later be repeated; consumers must
handle that uncertainty.

PostgreSQL tests cover start-before-handler ordering, success and failure
outbox transitions, retry and exhausted budget, prestart decline, cancellation
request preservation, and handler timeout.

See [attempt-start boundary](0019-claim-and-attempt-boundary-contract.md),
[worker retry](0042-worker-retry.md), and
[active design](0002-wdrr-scheduler-design.md).
