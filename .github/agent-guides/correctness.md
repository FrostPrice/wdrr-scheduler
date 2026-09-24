# Scheduler correctness guide

Read the active [WDRR design](../../docs/0002-wdrr-scheduler-design.md) before
changing scheduling or lifecycle behavior. This guide is a review checklist;
the design owns the full contract. Resolve undecided product semantics in
Milestone 0 and record the decision before coding around it.

## Scheduling and replicas

- Identify the fairness partition `(namespace, tenant, provider)` and the
  configured user-rate scope for every claim. Do not derive either from a pod
  or worker ID.
- WDRR adds quantum once per visit, caps deficit, spends positive job cost, and
  persists the cursor/visit phase. A queue with remaining spendable credit can
  retain the cursor. A bounded scan must resume until all active queues have
  had a chance; Redis hints cannot make a queue invisible.
- A claim must lock and verify the current coordinator fence and recheck head,
  deadline, prospective rate, cost, and concurrency before committing a job
  lease. Existing job leases remain valid after coordinator takeover and are
  fenced by their own tokens.
- There is at most one leased head in a user/provider FIFO in strict mode.
  Retry or a queue hold blocks only that FIFO. Continue promptly past an
  ineligible user while another is ready; a bounded scan cannot report idle
  merely because its budget ended. Provider partitions make progress
  independently. See the accepted [flow policy](../../docs/0013-work-conserving-provider-flow.md).

## Transaction boundaries

- Use PostgreSQL server time for rate slots, eligibility, expiry, and leases.
  Persist WDRR movement, concurrency, and the job lease atomically at claim;
  do not charge user/provider start-rate slots there. Bound unstarted leases.
- Acquire shared rows in the documented order: global capacity if needed,
  partition, scoped user-rate state if needed, user queue, then job. Revalidate
  any keys discovered before locks. Keep transactions short and retry deadlocks
  with a bound.
- Idempotent admission must not allocate another FIFO sequence or charge quota
  for the same logical job. Terminal transitions update head, counters, and
  outbox exactly once. Verify stale lease tokens fail safely.
- A worker atomically rechecks and charges provider/scoped-user start-rate
  slots and marks attempt start in a fenced transaction before calling an
  external provider. Call start does not release the provider concurrency
  permit. Expired leases before and after attempt start have different retry
  implications. An uncertain external result remains an at-least-once risk.
  Follow [decision 0014](../../docs/0014-provider-rate-and-concurrency.md);
  resolve its unstarted-lease handoff before implementing the claim path. The
  [0017 handoff proposal](../../docs/0017-unstarted-lease-handoff-proposal.md)
  contains candidate refund, capacity, and timeout semantics, not accepted
  behavior.

## Lifecycle and integration

- Applications may request idempotent cancel, expire, quarantine, and release.
  The scheduler also enforces persisted deadlines when application automation
  is delayed or absent.
- A sidelined quarantined job leaves the active FIFO; release admits a linked
  successor at the tail. A queue hold preserves the FIFO and blocks it until
  released. Leased work cannot be presumed unexecuted after attempt start.
- Record outcome and delivery intent together in the transactional outbox.
  The publisher may repeat a delivery ID; consumers must be idempotent.
- L1 memory and Redis hold only rebuildable caches, candidate hints, or
  management views. Test the authoritative PostgreSQL fallback under stale,
  missing, and unavailable caches.
