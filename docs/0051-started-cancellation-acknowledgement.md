# 0051 — Started cancellation acknowledgement

Status: Accepted Milestone 4 implementation slice.

## Context

A cancellation request made after attempt start preserves the worker lease.
Previously, even after the handler returned a retryable or terminal failure,
the request waited for lease expiry before the cancellation reaper could
advance the FIFO. A confirmed provider success must remain visible as success.

## Decision

The current started worker may acknowledge a requested cancellation with its
lease token, worker identity, and attempt number. The PostgreSQL adapter
rechecks the request under the established capacity, partition, queue, and job
locks. It atomically marks the job `cancelled`, releases the in-flight and
pending reservations, advances the FIFO, and writes one bounded application
event and audit row. Duplicate acknowledgement returns the committed delivery
ID. A stale or expired lease cannot acknowledge; the existing reaper remains
the fallback. The application event must explain external-result uncertainty.

When the handler returns a retryable or terminal failure and a cancellation
request won the race, the worker acknowledges it promptly. When the handler
confirms success, the success transition wins and clears the request flag;
the earlier request remains in audit history. A timed-out handler has an
uncertain result and leaves the lease for recovery.

## Consequences

Cancellation no longer waits for lease expiry after a live worker has
finished with a non-success result. The worker cannot claim that an external
call was undone. Event bodies and classification remain application owned.

Related: [active design](0002-wdrr-scheduler-design.md),
[application cancellation](0040-application-cancellation-request.md),
[leased recovery](0041-leased-cancellation-recovery.md), and
[worker execution](0044-claimed-job-execution.md).
