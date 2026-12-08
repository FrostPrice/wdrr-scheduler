# 0101 — Audited repair transaction-conflict retry

Status: Implemented; application-writer coverage audited.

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

- [x] Head/atomic queue retry exact corrections and audit once, preserve unrelated
  state and credit rules, and revalidate budget/count/sequence/policy refusals.
- [x] Partition/global retry fresh bounded counts under the right locks, preserve
  other scopes, and revalidate current limits/membership and actual before values.
- [x] All ports cover exhaustion/nonretryable/legacy/drop and competing repair/
  membership changes; direct/shared/management and workspace checks pass.
- [x] Audit production writer entry points for explicit retry coverage and record
  evidence/limits in the inventory and milestone without closing unrelated work.

## Consequences

This closes planned application-writer retry integration when the coverage audit
passes, not the entire main implementation or deployment acceptance. SQLSTATE
injection is not an engine deadlock-cycle or ambiguous wire-commit drill. Dedicated
load execution remains deferred under 0094.

## Production writer coverage audit

Source reviewed at `e3e41c2`, after both repair implementation commits. Review
started from mutating SQL and executed statements in the
[PostgreSQL source](../crates/wdrr-scheduler-postgres/src), then traced every
public mutation port/inherent method, private retry boundary and delegated
recovery constructor. All 31 writer/recovery modules expose an explicit retry
constructor: 27 execute SQL and four forward policy to a shared recovery writer.
Constructor presence alone was not accepted as evidence of call-path coverage.

| Modules | Mutating entries | Confirmed retry boundary | Decision/evidence |
| --- | --- | --- | --- |
| `admission` | `admit` | Full original admission transaction | [0090](0090-bounded-admission-transaction-retry.md) |
| `coordinator` | `acquire`, `renew` | Shared transition retains optional expected fence | [0091](0091-fenced-dispatch-transaction-retry.md) |
| `ring`, `claim` | `prepare`, `claim` | Full original budget/candidate/fence/token transaction | [0091](0091-fenced-dispatch-transaction-retry.md) |
| `attempt_start`, `decline`, `lease_renewal` | `start`, `decline`, `renew` | Full token/claim/attempt transaction; decline's shared release retains expired-only flag | [0092](0092-worker-handoff-transaction-retry.md) |
| `completion` | Success, failure, started cancellation `acknowledge` | Shared terminal transaction; aliases and public outcome/error mappings follow classification | [0093](0093-worker-outcome-transaction-retry.md) |
| `retry` | `schedule_retry` | Original attempt/budget/delay; fresh readiness | [0093](0093-worker-outcome-transaction-retry.md) |
| `cancellation` | `cancel`, `cancel_scoped` | Original command and optional scope discovery/transaction | [0095](0095-application-lifecycle-transaction-retry.md) |
| `expiry` | Global/partition passes and scoped/unscoped job expiry | One candidate transaction; discovery/pass stays outside | [0095](0095-application-lifecycle-transaction-retry.md) |
| `handoff_recovery` | `recover_expired` | Constructor forwards policy to decline; each release revalidates expired-only authority | [0096](0096-lifecycle-recovery-transaction-retry.md) |
| `started_lease_recovery` | `recover_expired` | One candidate transaction with original delay | [0096](0096-lifecycle-recovery-transaction-retry.md) |
| `exhausted_lease_recovery` | `fail_exhausted` and shared terminal reasons | One candidate terminal transaction | [0096](0096-lifecycle-recovery-transaction-retry.md) |
| `leased_expiry`, `leased_cancellation_recovery`, `insufficient_window_recovery` | Deadline, cancellation, insufficient-window passes | Constructors forward policy to shared exhausted-lease writer; reason stays fixed | [0096](0096-lifecycle-recovery-transaction-retry.md) |
| `outbox_dispatch` | `dispatch_one` | Independent single-statement claim/ack loops; publisher outside both | [0097](0097-publication-retention-transaction-retry.md) |
| `retention` | `scrub` | Whole atomic bounded pass | [0097](0097-publication-retention-transaction-retry.md) |
| `queue_hold`, `queue_weight` | `set_held`, `set_weight` | Full desired-state transaction | [0098](0098-queue-mode-control-transaction-retry.md) |
| `partition_pause` | `set_paused`, `set_draining` | Separate original command transactions on the same configured repository | [0098](0098-queue-mode-control-transaction-retry.md) |
| `provider_rate`, `provider_concurrency`, `unstarted_capacity` | Rate, concurrency and handoff-cap setters | Full original desired policy transaction; inspections excluded | [0099](0099-provider-policy-transaction-retry.md) |
| `retry_wake` | `wake_retry`, `wake_scoped_retry` | Original observed-version command and optional scope | [0100](0100-retry-wake-provisioning-transaction-retry.md) |
| `provisioning`, `capacity_provisioning` | `provision` | Full create-only transaction after actor validation | [0100](0100-retry-wake-provisioning-transaction-retry.md) |
| `head_repair`, `queue_repair` | `repair_head`, `repair_queue` | Full locked recount/correction/audit with original budget | This decision; `queue_repair_retry_postgres` |
| `counter_repair` | Partition/global repair | Separate full recount/correction/audit transactions | This decision; `counter_repair_retry_postgres` |

Executed SQL inside retry boundaries retains raw errors as
`TransactionFailure::Storage`; pure decoding/validation remains nonretryable
`Domain`, including legacy public Unavailable variants. The remaining early
Unavailable mappings were checked: bounded recovery/expiry discovery reads stay
single-attempt, while coordinator/queue-hold conversions are decoding, not SQL
execution. Read-only inspection/reconciliation and schema migration tooling
(`migrate_postgres`, delegated to SQLx) are outside application-writer retry
configuration. Database triggers run inside their calling writer transaction.

All `new(pool)` constructors intentionally remain single-attempt. Configuring one
adapter does not configure siblings, runners or application SQL automatically.
Evidence in the linked decisions includes rollback/race fixtures and a shared
actual engine serialization conflict. It does not claim real engine deadlock
cycles, wire acknowledgement loss, deployment failover or deferred load acceptance.
Update this audit when adding another durable writer or changing its retry boundary.

Later additions: decision [0102](0102-shared-user-rate-controls.md) adds the
`user_rate` writer with an original desired-policy transaction. Decision
[0107](0107-durable-audit-reporting.md) adds `audit_reporting`: create-only binding
and one bounded historical backfill transaction each retry independently with
the original command/identity/limit. The frozen checkpoint and binding are
reloaded under their singleton lock; sink calls are never inside retry. Reporting
claim and acknowledgement now have separate transaction retry boundaries. Claim
may reselect current eligible intent after a known abort; ack retains the original
receipt and rechecks generation/expiry. Neither loop invokes a sink. Independent
claim/ack injection fixtures prove rollback and refuse nonretryable errors.
