# 0047 — Continuous bounded lifecycle recovery

Status: Accepted implementation slice.

## Context

PostgreSQL exposes bounded, fenced operations for expired handoffs, unleased
jobs, expired started attempts, exhausted attempts, leased deadlines, and
leased cancellation requests. Applications need a stoppable loop to invoke
them regularly after worker failures or missed automation.

## Decision

`wdrr-scheduler-runtime::RecoveryRunner` executes at most one caller-bounded
batch for each category per cycle. It checks requested leased cancellation,
leased business deadline, expired unstarted handoff, unleased business
deadline, exhausted started lease, insufficient retry window, then
remaining-budget started lease. Each
PostgreSQL adapter independently rechecks eligibility and lease authority, so
multiple replicas may run recovery concurrently.

The caller provides retry policy, a positive started-attempt retry delay,
reason-specific outbox events and body limit, batch size, cycle timeout, and
positive busy, idle, and transient-error delays. A cycle that changes work
waits the busy delay; an empty cycle waits the idle delay. Transient database
errors and cycle timeouts wait the retry delay. Invalid durable state and
invalid event or retry inputs stop the loop for operator attention. A Tokio
watch signal stops between cycles or during a delay. If a cycle times out,
some transactions may already have committed; subsequent cycles safely
recheck durable state.

## Consequences

Recovery no longer depends on an application manually invoking each adapter.
This loop does not own a process, derive application events, choose deployment
defaults, or change the transaction boundaries documented in
[0031](0031-unstarted-handoff-recovery.md),
[0036](0036-unleased-expiry.md),
[0037](0037-started-lease-retry-recovery.md),
[0038](0038-exhausted-started-lease-recovery.md),
[0048](0048-insufficient-retry-window-recovery.md),
[0039](0039-leased-deadline-expiry.md), and
[0041](0041-leased-cancellation-recovery.md). A timeout may leave a partial
cycle, but each completed transition remains atomic with its counters and
outbox record.
