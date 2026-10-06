# 0048 — Terminal recovery for an insufficient retry window

Status: Accepted Milestone 4 implementation slice.

## Context

An expired started lease may still have attempt budget while the
application-supplied retry delay no longer fits before its business deadline.
The started-lease retry adapter correctly leaves this job untouched, but
exhausted-budget and deadline reapers do not yet select it. Without a separate
terminal transition, it retains its in-flight reservation and FIFO head until
the business deadline passes.

## Decision

`InsufficientWindowRecoveryRepository::fail_insufficient_window` scans a
bounded number of expired started leases with a positive prior attempt count,
remaining retry budget, no cancellation request, and an unelapsed business
deadline. It uses the same positive caller-supplied retry delay as the
started-lease reaper. A lease is eligible when its deadline is no later than
database time plus that delay. Submicrosecond fractions are truncated to the
same PostgreSQL microsecond precision used by started-lease retry recovery.

For each candidate, PostgreSQL rechecks the token, FIFO head, attempt marker,
budget, deadline, and insufficient window under global capacity, partition,
queue, and job locks. A successful transaction marks the job `failed`, clears
the lease, advances FIFO, releases in-flight and pending counts, and records a
deterministic outbox event and audit row. An expired business deadline routes
to the separate leased-deadline reaper. A cancellation request routes to the
leased-cancellation reaper. Competing reapers and late workers cannot repeat
the transition.

The [continuous recovery runner](0047-continuous-recovery-runner.md) invokes
this category after exhausted-budget recovery and before started-lease retry
recovery, using a caller-supplied event body for this failure reason.

## Consequences

An expired started attempt does not hold capacity or block its FIFO solely
because the selected retry delay cannot fit. This terminal result does not
assert whether the external provider call succeeded. The application still
owns failure classification, retry timing, and an idempotent external request
strategy. See [0037](0037-started-lease-retry-recovery.md),
[0038](0038-exhausted-started-lease-recovery.md), and the
[active design](0002-wdrr-scheduler-design.md).
