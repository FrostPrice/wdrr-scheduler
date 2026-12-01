# 0083 — Required retention, optional quarantine

Status: Accepted scope correction; effective immediately.
Amends [0082](0082-optional-quarantine-and-retention.md) and supersedes its
retention/cleanup deferral. Its quarantine/successor-release deferral remains.

## Context

Decision 0082 grouped job quarantine and storage cleanup as optional enhancements.
The clarified requirement distinguishes them: retention and cleanup are necessary
scheduler maintenance; individual-job quarantine is not needed in current scope.

## Decision

Restore configurable retention and safe cleanup/scrubbing as required planned
work. It covers eligible terminal job data/payloads and published outbox history,
with explicit treatment of audit/history records according to application policy.
Different data classes may have different retention windows, including keeping
some metadata indefinitely. Required retention support does not mean deleting
every data class on one fixed TTL.

Keep job quarantine/sideline and linked successor-at-tail release as optional
future enhancements, only if needed. Existing queue hold/release remains an
independent implemented control and does not depend on job quarantine.

Plan retention policies and bounded maintenance in Milestones 0/4 and validate
their storage impact and safety in load/cutover acceptance. Before implementation,
define eligible states, retention windows, batch limits, audit/archive behavior,
foreign-key/outbox-history handling, and the required idempotency horizon.
Applications own their business-data policies and supply configuration; no
numeric defaults, cleanup API, or deletion algorithm is selected here.

Cleanup must preserve active/leased work, unpublished delivery intent, and
records still required for idempotency, publication, audit, or application
reconciliation. Removing a terminal job ID must not silently permit duplicate
admission within the promised deduplication horizon. Physical deletion, payload
scrubbing, and archived/minimal metadata require an explicit design appropriate
to those guarantees. Keep cleanup bounded and off the scheduling hot path.
Business-deadline expiry remains the supported active lifecycle transition;
retention is separate storage maintenance after work is no longer active.

This is a planning/documentation correction only. Retention is required but
unimplemented; no deletion, TTL, migration, quarantine operation, or runtime
behavior is added. Existing stored records and durability contracts are unchanged.

## Acceptance checklist

- Baseline, active design, roadmap, and agent guides distinguish required
  retention/cleanup from optional job quarantine/successor release.
- Required work includes policy decisions, bounded maintenance, and safety tests;
  quarantine implementation/tests remain outside current acceptance.
- Preserve existing queue controls and scheduling/durability contracts without
  presenting planned cleanup as available today.
- Verify changed Markdown links/diffs and record the scope correction separately
  in milestone progress. No unrelated Rust tests are needed for docs-only changes.

## Consequences

Project status must report retention/cleanup as required remaining work and
quarantine as an optional enhancement. Storage maintenance can be designed and
implemented independently of job quarantine.
