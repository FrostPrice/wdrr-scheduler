# 0065 — Audited provider start-rate updates

Status: Accepted Milestone 5 implementation slice.

## Context

[0014](0014-provider-rate-and-concurrency.md) requires durable, versioned,
audited rate changes without catch-up bursts. Initial policy provisioning is
create-only. The current next slot is not enough to preserve the last-start
bound across repeated changes, because an earlier update may extend that slot.

## Decision

Expose a validated provider-only start interval, an application-authorized
rate-update port, and a separate read-only policy inspection port. Positive
intervals use the existing conservative microsecond normalization. Commands
carry partition, actor, reason, and desired interval; they change neither
provider concurrency nor any scoped-user rate policy.

Persist a positive provider rate-policy version and an optional last authorized
start anchor on the partition. The forward migration initializes version one
and derives existing anchors from the committed next slot minus the old interval.
That derivation is valid for the pre-update adapter, which advances slots only
at attempt start. A partition with no next slot keeps a null anchor. This is
metadata migration, not provisioning of deployment policy defaults.

A second forward migration installs a narrow compatibility trigger for older
replicas. It recognizes a provider-slot advance with the same version/interval,
a one-permit unstarted decrement, and an unchanged anchor. It derives the legacy
start anchor from that write. It does not infer a start from policy updates,
reservation releases, or a new writer's explicit anchor. The trigger and function
can be replayed without rewriting existing anchors.

Successful attempt start stores its existing conservative rate anchor with the
provider slot and job marker in the same transaction. Blocked, stale, or rolled
back attempts do not advance it. Policy changes and starts serialize on the
normal partition writer lock; no provider call occurs in the transaction.

A changed interval sets the next slot to the latest of database time, the old
committed next slot, and the stored last-start anchor plus the new interval.
Thus a slower rate applies to subsequent authorizations, while a faster rate
cannot pull an already committed slot forward. Repeated changes use the original
last-start anchor rather than reconstructing it from a previously extended slot.
Downtime creates no accumulated start credit. Existing unstarted claims must
still pass the normal current-rate check at attempt start.

Increment the policy version once per actual change and audit previous/current
intervals, versions, slots, and the retained last-start anchor with actor/reason
in the same transaction. Audit failure rolls the update back. Matching current
values return the stored snapshot without modifying timestamps, version, or audit.
Commands are serialized setters, not compare-and-swap operations; an intervening
different setting makes a later command a new change. Missing partitions return
`NotFound`. Version exhaustion and unrepresentable resulting timestamps refuse
mutation with sanitized errors.

Inspection returns the validated interval, policy version, last-start anchor,
and next slot in one read-only statement. No result authorizes execution.

## Consequences

Applications can safely tune provider start spacing independently of WDRR,
user rate, concurrency, and pause/drain controls. Lease tokens, job counters,
FIFO, and permits remain intact. The application's authorization and retry
policy remain outside the adapter. Numeric deployment ranges, concurrency
reconfiguration, user-rate mutation, and a management router remain separate
work; this slice does not change their guarantees.

Related: [attempt start](0029-fenced-attempt-start.md),
[provider limits](0015-provider-limits-value-contract.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
