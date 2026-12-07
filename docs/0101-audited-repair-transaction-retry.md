# 0101 — Audited repair transaction-conflict retry

Status: Accepted; implementation in progress.

## Context

Decision 0100 completes conditional wake and create-only setup retries. Audited
head/queue/partition/global repair remains single-attempt. Repair must recount
current durable membership under writer locks after a confirmed abort rather
than apply a previously observed correction or enlarge a verification budget.

## Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to head repair,
atomic queue repair and counter repair repositories. Counter repair's policy
covers both partition and global ports. Preserve single-attempt `new` and all
existing sanitized errors/outcomes. Reuse 0090's bounded known-abort classifier
for executed SQLSTATE `40001`/`40P01` only. Domain/decode errors, connection or
unknown-commit failures and successful no-op/refusal outcomes never retry.

Retain original exact scope, actor/reason and verification limit. Drop the
aborted transaction before sampling/waiting; reacquire normal writer locks and
recount at most that same limit plus one. No prior read/check/report supplies
correction values. Recheck current policy limits and sequence bounds each time.
Incomplete, above-policy, missing and head-only count-mismatch observations stop
normally without mutation/audit. A competing successful repair can make retry a
no-op. A later distinct drift is corrected from its actual locked before values.

Head-only repair retains its count-equality condition and clears earned credit
only when repairing the head. Atomic queue repair corrects head/count together;
head changes clear credit/funded visit, count-only changes retain them. Partition
repair recounts pending/in-flight/unstarted under the partition lock. Global
repair recounts active pending membership under the singleton capacity lock.
Neither port changes other scopes. Correction and audit commit together once;
aborted attempts contribute neither. Preserve jobs, leases, FIFO allocators,
rates, modes, policies, coordinator and outbox. Current over-limit reservations
remain a conservative refusal, even after a deliberate concurrency decrease.

Application authorization and operation deadlines remain outside retry; deadlines
include lock/database waits and backoff. Dropping backoff starts no later work.
No core port, schema, HTTP or default policy changes. Read-only reconciliation
remains independent and never authorizes a repair.

## Acceptance checklist

- [ ] Head/atomic queue retry exact corrections and audit once, preserve unrelated
  state and credit rules, and revalidate budget/count/sequence/policy refusals.
- [ ] Partition/global retry fresh bounded counts under the right locks, preserve
  other scopes, and revalidate current limits/membership and actual before values.
- [ ] All ports cover exhaustion/nonretryable/legacy/drop and competing repair/
  membership changes; direct/shared/management and workspace checks pass.
- [ ] Audit production writer entry points for explicit retry coverage and record
  evidence/limits in the inventory and milestone without closing unrelated work.

## Consequences

This closes planned application-writer retry integration when the coverage audit
passes, not the entire main implementation or deployment acceptance. SQLSTATE
injection is not an engine deadlock-cycle or ambiguous wire-commit drill. Dedicated
load execution remains deferred under 0094.
