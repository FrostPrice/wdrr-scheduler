# 0082 — Optional quarantine and retention enhancements

Status: Amended by [0083](0083-required-retention-optional-quarantine.md).
The retention/cleanup deferral below is superseded; retention is required planned
work. The quarantine/successor-release deferral remains in effect.
Amends [0001](0001-architecture-decisions.md),
[0002](0002-wdrr-scheduler-design.md), and
[0003](0003-implementation-plan.md).

## Context

The baseline design and roadmap treated job-sideline quarantine, release through
a linked successor, and retention/payload-scrubbing automation as required
lifecycle work. The current product scope does not require these capabilities.
Their absence should not be reported as a production-readiness blocker or an
unfinished mandatory Milestone 4 outcome.

## Decision

Defer individual-job quarantine/sideline, successor release, retention automation,
terminal/audit/payload cleanup, and payload scrubbing as optional enhancements.
Implement them only when an application or operational requirement justifies the
scope. They are excluded from current milestone acceptance, release gates,
mandatory benchmark scenarios, and completion estimates. No retention defaults
or cleanup implementation are prerequisites for the present scheduler scope.

Supported cancellation, business-deadline expiry, lease-safe recovery, queue
hold/release, FIFO, quotas, fencing, audit, and transactional outbox behavior
retain their existing requirements. Business-deadline expiry controls whether
active work may execute; it is distinct from optional retention/deletion of
stored history or payloads. Existing queue hold/release is an implemented
independent control, not the deferred job-sideline feature.

This decision changes documentation and planning only. Reserved schema states
and existing records remain intact. It adds no deletion, TTL, scrubbing,
quarantine command, or new data-handling obligation to the library. Applications
retain ownership of their own business-data retention and storage provisioning.
Existing job-ID idempotency and outbox delivery contracts are unchanged; deferral
does not authorize purging deduplication records, active/leased jobs, or unpublished
events. No supported API may raw-delete active or leased work.

The previously described sideline/release and cleanup design is conditional
future guidance. If the enhancement is later selected, review its requirements
then, including audit, retention safety, lease uncertainty, capacity, outbox,
deduplication, and successor-at-tail FIFO semantics. Its implementation will need
its own acceptance checklist and tests; those are not required today.

## Acceptance checklist

- Baseline, active design, roadmap, and agent guides identify these capabilities
  as optional and exclude them from present milestone/release gates.
- Retain supported lifecycle and queue controls, application ownership, and
  existing durability/deletion constraints without implying optional APIs exist.
- Keep future enhancement ideas discoverable separately from required work.
- Verify changed documentation links and diffs; no runtime or schema changes and
  no unrelated Rust test run are needed for this documentation-only decision.

## Consequences

Project status should prioritize remaining scope and production validation,
such as workload/SLO decisions, deployment/failover/load evidence, and any
explicitly required administration. Quarantine and retention can be added later
when needed without holding up the current scheduler's acceptance.
