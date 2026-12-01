# 0081 — Application timeouts and the handler execution budget

Status: Implemented naming and application-ownership clarification.
Amends [0010](0010-execution-timing-contract.md),
[0018](0018-handoff-limits-value-contract.md), and
[0044](0044-claimed-job-execution.md).

## Context

The application owns provider execution through `JobHandler`, but the scheduler's
`ExecutionTiming::request_timeout` name suggests ownership of provider HTTP/SDK
timeouts. The existing worker actually wraps the entire handler future. The
provider-timeout recovery drill also describes a stalled handler as if it were
an application-reported transport timeout. These are separate events.

## Decision

Applications configure their provider-client timeouts, interpret transport errors
and external uncertainty, manage provider idempotency, and return `Succeeded`,
`Retryable`, or `TerminalFailure`. The scheduler receives only this generic
outcome and enforces durable lease, retry-budget, deadline, cancellation, rate,
and FIFO rules. It does not inspect or classify a provider timeout.

Rename the outer execution budget to `handler_timeout` throughout core, durable
claim budget calculations, worker, tests, and current documentation:

- `ExecutionTiming::handler_timeout()` replaces `request_timeout()`.
- `ExecutionTimingError::HandlerTimeoutNotBelowLease` replaces
  `RequestTimeoutNotBelowLease`; validation messages use handler terminology.
- `ExecutionTiming::new` retains its positional arguments and timing rules.
  Handoff plus handler budget plus safety margin must still fit the lease,
  preserving conservative PostgreSQL microsecond normalization.
- The worker still applies the outer timeout to `JobHandler::execute`. Exhaustion
  returns `HandlerTimedOut` and leaves the started lease/reservation for safe
  recovery, without guessing an external result. This also handles non-provider
  application code that never returns. Dropping a future does not prove external
  work stopped; a Tokio timeout cannot preempt blocking/non-yielding code.

An application that wants to report its own provider timeout should return a
chosen generic outcome before its outer handler budget expires. Its own timeout
may be shorter than the handler budget, which remains below the lease duration.
The scheduler then follows the ordinary fenced success/failure/retry path. A
reported retryable result alone never authorizes a durable retry.

This is an explicit pre-release Rust source change: callers update the accessor
and error variant. Do not retain a misleading provider/request alias. Serialized
HTTP contracts, metrics, database columns (including the already generic
`start_budget_us`), persisted values, scheduling algorithms, and runtime timing
semantics remain unchanged. No migration or new dependency is required.

## Acceptance checklist

- Rename core field/parameter/accessor, validation variant/messages, callers,
  and Rust public API checks; retain argument order and all timing inequalities.
- Verify application-owned timeout results can choose retryable or terminal
  classification and complete through normal fenced transitions before the
  outer handler budget expires.
- Retain the outer-exhaustion test/drill proving uncertain work remains leased
  until safe recovery; describe it as handler-budget exhaustion, not provider
  timeout detection.
- Update relevant guides, active design, predecessor pointers, runbooks, and
  source migration guidance. Keep actual application/management HTTP request
  timeouts distinct. Relevant core, PostgreSQL handoff/claim/start, runtime, and
  recovery-drill tests pass; record verification separately in milestone progress.

## Consequences

Applications own provider-specific policy while generic execution safety remains
in the scheduler. A handled transport timeout can resolve promptly through a
reported outcome; a missing handler result remains a lease-recovery concern.

## Implementation evidence

The renamed accessor and validation variant are used throughout core, claim
budget calculations, worker, and public API tests. No deprecated alias or schema
migration was added. PostgreSQL still persists the same generic start budget.
Two real PostgreSQL worker tests verify application-caught timeouts independently
choose retryable and terminal outcomes, release reservations through normal
fenced transitions, and preserve/advance FIFO appropriately. Existing handler
budget exhaustion retains the uncertain started lease and safe recovery path.
All 97 core tests and 28 affected PostgreSQL/runtime/drill tests passed, with no
failures or ignored tests, plus workspace compilation, Clippy, formatting,
doctests, generated-artifact checks, and changed Markdown link checks. HTTP
contracts and live workflow artifacts are unchanged.
