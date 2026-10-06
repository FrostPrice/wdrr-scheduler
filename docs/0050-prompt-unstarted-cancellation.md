# 0050 — Prompt cancellation before attempt start

Status: Accepted Milestone 4 implementation slice.

## Context

The application cancellation command previously marked every leased job for
recovery after lease expiry. A claim with no committed attempt marker has not
authorized a provider call. Keeping that reservation until expiry delays the
next FIFO head and consumes capacity unnecessarily.

## Decision

Under the existing global capacity, partition, queue, and job locks, the
command checks the durable attempt marker. A leased job with no marker is
terminalized immediately. The transaction clears its lease, releases its
in-flight and unstarted reservations, advances the FIFO head, decrements
pending quotas, and inserts the cancellation outbox event and audit row.
Repeated commands return the committed delivery ID without another update.
An outbox failure rolls back the entire transition.

The job lock serializes cancellation with attempt start. If attempt start
committed first, the command retains the existing durable request behavior;
the active lease and reservations remain until lease-safe recovery. An expired
legacy request on an unstarted lease remains eligible for the existing reaper.

## Consequences

An application can promptly cancel a claimed job before any provider call is
authorized. A worker holding the former claim observes a stale lease and does
not execute the handler. Started attempts retain the uncertainty and recovery
rules in [0040](0040-application-cancellation-request.md) and
[0041](0041-leased-cancellation-recovery.md). A live worker can now
[acknowledge started cancellation](0051-started-cancellation-acknowledgement.md)
after a non-success handler result.

Related: [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
