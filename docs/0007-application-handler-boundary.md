# 0007 — Application handler boundary

Status: Accepted for the Milestone 1 handler-port slice. Superseded by: none.
Amended by: [0019](0019-claim-and-attempt-boundary-contract.md), which
separates prestart `ClaimedJob` from the handler's `StartedAttempt` input.

## Context

Applications must supply provider-specific execution without making the core
depend on a transport, provider SDK, or business payload. A handler call can
have an uncertain external result, while the scheduler's durable job outcome
must be decided by a fenced repository transition. These are different facts.

## Decision

- `JobHandler` is an object-safe, asynchronous application interface. Its
  borrowed `StartedAttempt` input carries the stable job ID, payload or
  reference, positive attempt number, and lease context. Its boxed, `Send`
  future does not require a particular async runtime or external crate.
- Applications configure provider-client timeouts and interpret their errors in
  the handler. The scheduler's independent outer `handler_timeout` budgets the
  whole handler future and does not classify transport errors; see
  [0081](0081-application-timeouts-and-handler-budget.md).
- A handler returns `HandlerOutcome`: success, retryable failure with a bounded
  error code, or terminal failure with a bounded error code. It cannot return
  scheduler-only states such as already completed or expired.
- The future worker must durably mark attempt start before invoking a handler.
  After it returns, a fenced repository transition rechecks the current lease,
  deadline, cancellation, and retry policy before recording a durable
  `JobOutcome`. A handler's `Retryable` result alone never authorizes a retry.
- External calls run outside PostgreSQL transactions and may repeat after an
  uncertain failure. Applications should pass the stable job ID as a provider
  idempotency key where supported.

## Consequences

Provider adapters can be selected dynamically without binding the crate to an
executor or transport. The boxed future has a small per-call allocation; the
boundary prioritizes object-safe integration over a zero-allocation generic
handler. This slice supplies no worker loop, timeout, durable transition, or
external execution implementation.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
