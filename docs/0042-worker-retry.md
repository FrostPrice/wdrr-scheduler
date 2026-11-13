# 0042 — Worker retry after a started attempt

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

[0070](0070-audited-retry-wake.md) adds an application-authorized, audited delay
override for an observed retry cycle without changing this worker transition.

## Context

A worker can receive a retryable outcome while its started attempt still owns
the lease. Waiting for lease expiry holds provider capacity unnecessarily.
The worker needs a fenced way to release that capacity and retain the FIFO head.

## Decision

- `RetryRepository::schedule_retry` accepts the committed `StartedAttempt`,
  a bounded attempt policy, and a positive caller-selected delay. Failure
  classification and jitter selection remain application policy.
- PostgreSQL locks the partition, user queue, and job, checks the worker and
  lease token, attempt marker and number, retry budget, cancellation request,
  business deadline, and current lease. A retry must become ready before the
  deadline.
- In one transaction it moves the job to `retry_wait`, clears the lease and
  marker, increments its transition version, releases one in-flight permit,
  and records an audit entry. It preserves pending counters and FIFO position.
  Repeated or late calls return a stale lease outcome without another release.
- This transition records no terminal outbox event. The eventual terminal
  result still writes its event through the terminal transaction.

## Consequences and remaining work

The worker can promptly release a retryable started attempt. The caller must
choose a delay and classify the handler result; no worker loop or jitter
policy is included. A retry after an uncertain external result may repeat the
provider call, so the application's idempotency policy still applies.

See [started-lease recovery](0037-started-lease-retry-recovery.md) and
[active design](0002-wdrr-scheduler-design.md).
