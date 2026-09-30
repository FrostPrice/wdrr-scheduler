# 0017 — Bounded claim-to-attempt handoff

Status: Accepted Milestone 0 policy; operational ranges and remaining
handoff transitions are open.
Superseded by: none.

## Context

[Decision 0014](0014-provider-rate-and-concurrency.md) reserves provider
in-flight capacity at claim but charges provider and scoped-user start-rate
slots only at fenced attempt start. A worker can stop, stall, or find that a
shared user-rate slot changed between those transactions. Without a bounded
handoff, unstarted leases can occupy every provider permit, and a released
claim can lose WDRR credit despite never starting an external call. The
existing [worker timing contract](0010-execution-timing-contract.md) bounds
the overall job lease but not this shorter handoff.

The provider partition is the shared dispatch lane for its user FIFO queues:
it owns WDRR selection, rate, concurrency, wake-up state, and inspection. It
does not stage selected jobs in a second durable provider FIFO. Such a backlog
could preserve stale order after user eligibility or policy changes and make
one user's work delay another's. The bounded provisional candidate allowed by
[decision 0013](0013-work-conserving-provider-flow.md) is not another queue;
it is revalidated before claim and attempt start.

## Decision

1. A partition has a positive `max_unstarted` count no greater than its
   `max_in_flight`, plus a positive, nonrenewable `handoff_timeout`. Claim only
   when an identified worker is ready to receive the lease, the prospective
   rate slots are due, both capacity counts allow it, and the selected FIFO
   head is eligible. The fenced claim transaction debits job cost, advances
   WDRR, increments both reservation counts, and stores a unique lease token,
   claim time, and handoff deadline. It charges neither rate slot nor attempt.
   A queue with an unstarted leased head earns no further quantum. The
   handoff cap limits speculative claims; its numeric value is not a default.
2. The worker promptly performs a short attempt-start transaction using
   PostgreSQL server time and the current job token. It locks authoritative
   partition and scoped-user rate state in the documented order, rechecks
   mode, cancellation, deadline, handoff deadline, policy version, and both
   slots. If all checks pass, it charges both rate slots, records the attempt
   marker and count, and decrements only `unstarted` in the same commit.
   `in_flight` remains reserved until fenced completion or safe recovery.
   The external call follows the commit, outside the transaction. A failed
   or delayed network call after the marker is an uncertain attempt; its rate
   slots cannot be refunded.
3. If a slot or mode changed before attempt start, the worker does **not**
   wait while holding a provider permit. It atomically declines the unstarted
   lease: invalidate its token, return the same FIFO head to pending, release
   both reservation counts once, and refund the debited job cost to that
   queue's deficit, capped by its current `max_deficit`. With unchanged
   policy this restores the pre-claim balance; a reduced cap may truncate the
   refund and must be audited. No attempt or rate slot is charged. Preserve
   the durable ring cursor and visit phase—do not grant another quantum or
   rewind other users' service. Persist an authoritative next-eligibility
   hint from the current policy to prevent immediate claim/decline churn;
   revalidate that hint when considering the queue again. A provider-wide
   slot delay yields a partition wake time, not a fake job deadline.
4. An unstarted lease expires at its handoff deadline and cannot be renewed
   before attempt start. A bounded PostgreSQL reaper performs the same fenced,
   idempotent decline and cost refund if the worker disappears. A late worker
   must fail its token check and cannot call the provider. Cancellation or
   business expiry instead takes its appropriate terminal path, releasing
   reservations and updating FIFO, counters, audit/outbox, and any residual
   credit consistently. An empty queue resets its deficit as usual.
5. The handoff timeout must leave enough of the existing job lease for a
   provider request and an explicit safety margin. Attempt start refuses a
   lease whose remaining lifetime is insufficient. The current maximum lease
   lifetime remains measured from initial claim; this policy does not
   silently extend it. Milestone 0 must select and validate operational
   timeout and margin ranges before worker implementation.

## Fairness and capacity limits

Cost refund preserves a temporarily leased queue's bounded credit without
giving it missed visits. It cannot retroactively reorder a claim that was
followed by other claims. Thus strict WDRR remains exact for **committed claim
decisions**; actual call-start order can differ when a worker stalls or a
prestart lease is declined. This is the accepted strict-mode fairness boundary,
not an implementation detail. Provider start-rate ceilings apply to fenced
attempt authorizations; actual network starts must be measured separately
because a worker may be delayed after authorization. If exact WDRR ordering of
*actual starts* is required later, the current two-transaction claim/worker
handoff is insufficient; an atomic select-and-start authorization path needs
a new design decision and verification.

A stalled worker may temporarily hold one permit until its handoff deadline.
With `max_in_flight = 1`, no design that reserves that only permit at claim
can let another user start before release; the bound is the handoff timeout.
With more capacity, other ready workers and users can progress while one
unstarted lease is stuck, subject to `max_unstarted` and shared provider
ceilings. This is bounded interference, not zero latency or a guarantee that
all provider slots fill during worker failure. Provider/user rate slots are
still globally serialized at attempt start, so released claims cannot create
a catch-up burst.

## Required implementation verification

- Simulate a worker dying before the attempt marker, another dying after its
  commit but before the network call, and a stale worker racing the handoff
  reaper. Assert exactly-once reservation release, token fencing, no rate or
  attempt charge before the marker, and no refund after it.
- Race two provider partitions for one tenant-global user rate slot. The
  losing worker must decline promptly; a different eligible user can take a
  later provider opportunity without an early call or extra quantum.
- Hold one unstarted lease while another ready worker and user progress with
  spare concurrency. Repeat at concurrency one and verify the stall ends by
  the handoff deadline rather than claiming immediate isolation.
- Repeatedly decline an over-cost or high-weight head, including after a
  policy change and cursor movement. Check bounded deficit, no duplicate FIFO
  lease, eventual service under sustained eligibility, and no unbounded
  claim/decline loop.
- Test cancellation, deadline expiry, pause/drain, scoped-user policy change,
  coordinator takeover, lost Redis hints, and the boundary where remaining
  lease time is too short to start a provider request.

Milestone 0 still needs numeric choices for `max_unstarted`, timeout, safety
margin, scan budget, and acceptable provider-start gaps. The
[value contract](0018-handoff-limits-value-contract.md) validates structural
cap and timing relationships without choosing operational values. Claim and
attempt-start transitions now implement the initial reservation and marker;
prompt decline and expired unstarted recovery are implemented; post-start
recovery and the worker remain open. Pure
[credit tests](0020-pure-wdrr-decision-engine.md) cover capped refund, not
fenced once-only release or crash recovery.

See the [active design](0002-wdrr-scheduler-design.md),
[work-conserving policy](0013-work-conserving-provider-flow.md), and
[milestone plan](0003-implementation-plan.md).
