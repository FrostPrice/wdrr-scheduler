# 0070 — Audited retry wake

Status: Accepted Milestone 5 implementation slice; extended by
[0073](0073-scoped-retry-wake-http.md).

## Context

Workers and recovery can schedule delayed retries, and inspection shows their
readiness times. Operators cannot currently shorten a retry delay through a
supported adapter after an outage is resolved. Changing readiness must not
revive terminal work, bypass FIFO, or accidentally target a later retry cycle.

## Decision

Expose an application-authorized per-job retry-wake command carrying actor,
reason, stable job ID, and the positive lifecycle transition version observed
for that retry. It changes only a future `ready_at` to PostgreSQL time for an
unleased, uncancelled `retry_wait` job that is still its user queue's head and
has an unelapsed business deadline. Missing jobs, stale versions, other states,
non-head jobs, cancellation requests, and elapsed deadlines refuse mutation.

Discover immutable routing identity without a job lock, then lock partition,
queue, and job in normal writer order and revalidate identity, version, state,
and head. No global capacity or user-rate lock is needed because membership,
reservations, and rate state do not change. An already due matching retry is a
no-op with no audit entry. Held or paused work may be made due, but retains its
hold/mode and all normal dispatch gates. Draining retains its existing semantics.

A successful wake records job/queue scope, actor, reason, old/new readiness, and
the unchanged retry transition version atomically. Audit failure rolls back the
readiness update. Recheck deadline safety on the write and after audit before
commit. There is no terminal event or outbox insertion for this administrative
readiness change.

Keep job state `retry_wait`, FIFO sequence/head, WDRR credit and ring position,
attempt count, lifecycle transition version, leases, counters, and rate slots
unchanged. The transition version identifies the existing retry cycle; it does
not increment for an in-cycle readiness adjustment. A repeat while that retry
is already due is a no-op. A normal claim advances the lifecycle version and
leaves retry-wait, already rejecting the older wake command. A subsequent retry advances the version again;
commands must use the value from inspection, not an assumed retry ordinal.
This is a conditional setter, not an operation ID with a permanently replayable
response.

The command waives an existing retry delay; it neither creates a retry cycle,
changes retry policy or attempt budget, nor authorizes provider execution.
Normal fenced preparation, claim, and attempt start still apply. Applications
must authorize this policy override. No HTTP router, bulk retry operation,
terminal-job replay, or wake notification transport is introduced.

## Acceptance checklist

- Object-safe command port with a bounded observed transition version.
- Replayable forward audit migration with scope/value constraints.
- Concurrent duplicate wakes produce one audit and preserve lifecycle state.
- Stale versions, leased/terminal/pending states, non-head work, cancellation,
  missing jobs, and elapsed deadlines cannot mutate readiness.
- Locked writer revalidation, audit rollback, and deadline-safe rollback.
- A real scheduled retry becomes claimable through the existing fenced path;
  FIFO, held/paused gates, attempts, counters, and outbox remain correct.

## Consequences

Operators can shorten a known retry cycle's delay using a reviewed, audited
command. They must inspect the current version again after a later retry cycle.
Scoped, authenticated HTTP retry wake is now provided by
[0073](0073-scoped-retry-wake-http.md) through a separate scoped port. Terminal
replay, automatic outage policy, user-rate mutation, other management HTTP, and
metrics remain separate work.
