# 0067 — Partition operational controls

Status: Accepted implementation contract for Milestone 5. Extended by
[0068](0068-unstarted-capacity-control.md) for unstarted-cap mutation and
conservative caller/stored claim bounds.

## Context

Pause/resume and provider start-rate changes exist, but operators cannot stop
admission while finishing queued work or change concurrency without raw SQL.
The initial schema forbids lowering concurrency below existing reservations,
contrary to the non-revoking reconfiguration policy in 0014.

## Decision

A drain command enters `draining` from active or paused mode under the normal
partition lock. It rejects new admissions while allowing fenced preparation,
claim, and attempt start for existing work. Retries retain their FIFO and rate
checks. Existing leases, WDRR credit, rate slots, and counters remain intact.
The command does not cancel jobs, wait for an empty partition, or automatically
change mode when empty. Existing inspection exposes pending/in-flight counts.

Stopping drain changes draining to active. A repeated target is a no-op. Stopping
drain on a paused partition returns `Paused`; ordinary pause/resume still refuses
draining, so the controls cannot silently undo each other's mode. Started
workers can finish in all modes. Legacy dispatch writers treat draining as
unavailable: during mixed-version rollout they remain safe but can delay drain
progress until upgraded. Deploy compatible dispatch writers before relying on
uninterrupted draining.

Provider concurrency updates set a positive PostgreSQL-integer maximum under
the partition lock, increment a dedicated positive policy version, and audit
before/after limits and versions. The unstarted cap is unchanged and remains a
lower bound for the requested maximum; reducing that cap is separate work.
Decreases may leave existing `in_flight` above the new maximum. Preserve those
leases and block new claims until the count falls below the maximum. Existing
unstarted claims may start because their permits are already reserved. Neither
start-rate policy nor worker timing/handoff configuration changes.

Remove only the original `in_flight <= max_in_flight` database check. Keep
nonnegative counts, `unstarted <= in_flight`, the unstarted cap, and all other
constraints. Read-only concurrency inspection reports current maximum,
unstarted cap, reservations, and policy version; it never authorizes execution.
Bounded counter repair retains its conservative refusal of counts above current
limits, even when an intentional decrease explains those counts.

Both setters return not-found for missing partitions, serialize concurrent
retries, and commit audit atomically. Matching concurrency values do not change
version or audit. Version exhaustion and invalid limits refuse mutation.
Applications authorize actors; no authenticated management router is added.

## Acceptance checklist

- Audited, idempotent drain/resume with paused-mode isolation and rollback.
- New admission blocked; duplicate admission and existing work still progress.
- Draining preparation, claim, start, completion, and diagnostics agree.
- Versioned concurrency increases/decreases preserve leases and block new claims.
- Concurrency inspection, concurrent no-ops, validation, overflow, and rollback.
- Fresh migration, upgrade/replay, catalog checks, and existing-path regressions.

## Consequences

A partition can finish accepted work without new admission, although held queues,
future retries, or unavailable providers can prevent it becoming empty. Operators
can reduce concurrency safely without revoking permits. Numeric deployment
ranges, user-rate mutations, unstarted-cap changes, and management HTTP remain
separate work.
