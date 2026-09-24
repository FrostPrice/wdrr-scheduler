# 0019 — Claim and started-attempt boundary

Status: Accepted for the Milestone 1 contract revision. Superseded by: none.

## Context

The accepted [provider rate policy](0014-provider-rate-and-concurrency.md)
and [bounded handoff policy](0017-unstarted-lease-handoff-proposal.md) make
claim and attempt start separate durable transactions. A claim reserves a
provider permit but does not charge rate slots or increment the attempt count.
The original `ClaimedJob` contract included `attempt_count` and was passed
straight to `JobHandler`, leaving its prestart versus post-start meaning
ambiguous. There is no claim repository or worker yet, so the public contract
can be corrected before those paths exist.

## Decision

- `ClaimedJob` represents only a fenced, unstarted job lease. It exposes the
  handoff deadline and `previous_attempts`: attempts already durably started
  before this claim, including uncertain attempts. The first claim has zero.
  A claim or prestart decline does not increment that count.
- `StartedAttempt` is the handler input after a successful fenced
  attempt-start commit. Its positive `attempt_number` is
  `previous_attempts + 1`; values above a PostgreSQL `INTEGER` or overflow
  are rejected. It retains the claim's job, worker, and lease context for the
  handler without implying that the external provider has already been called.
- `JobHandler::execute` accepts `StartedAttempt`, not `ClaimedJob`. A future
  repository must first verify the current token, mode, deadline, policy, and
  both rate scopes, then atomically record the marker and increment the
  durable count. Only after commit may the worker construct this handler
  input and call the provider outside the transaction. A public pure
  constructor cannot itself prove or perform that durable commit.
- A failed prestart handoff never creates `StartedAttempt`. Once attempt start
  commits, a worker failure before the network call is uncertain: the attempt
  and rate slots are not refunded. Completion and retry decisions still
  require fenced repository transitions.

## Consequences and verification

This revises the unreleased Rust public API and amends the original
[handler boundary](0007-application-handler-boundary.md); adapters using the
scaffold must update their handler signature. The current tests cover first
attempt, later attempt, count overflow, and consumer-facing handler
composition. They do not prove that the constructor follows a real database
commit. Milestone 4 integration tests must verify the marker-before-handler
ordering across worker crashes and replica contention.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
