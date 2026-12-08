# 0107 — Durable audit reporting delivery

Status: Implemented reference integration; application deployment/load acceptance remains separate.

## Context

M5.06 requires sending detailed audit/history to a reporting store or read replica.
The scheduler retains audit metadata indefinitely, but has no export receipt or
reporting sink. Advancing a read cursor by the greatest visible identity can skip
an earlier identity committed by a longer transaction. Periodically repeating all
retained history would avoid that loss but makes ongoing work grow with history.
We choose a separate delivery ledger and an application-owned reporting store.

## Decision and authority

Add transport-neutral core reporting identities, record/body bounds and delivery
ports; PostgreSQL owns capture, bounded historical backfill, claim generations
and acknowledgements. Runtime invokes an application `AuditSink` outside database
transactions and provides an explicit stoppable runner. No library selects a
reporting backend or installs a network client. Applications authorize this
whole-database audit export, credentials, hosting and protected sink access.
Existing partition/job/outbox/metrics permissions imply no reporting access. No
HTTP routes are added by this package; any later HTTP surface requires its own
independent contract and authorization.

Reporting conveys recorded audit history, not a complete provider-execution trace
or a new domain outbox. Audit coverage remains what the current durable writers
record; no missing admission/start event is invented. Job/outbox metadata remain
available through their existing reads. No payload bodies, provider credentials,
lease mutation tokens or outbox bodies are copied. Actor/reason and scoped audit
identities are protected reporting data, not log/metric labels. Reporting never
authorizes jobs, changes FIFO/credit/rates/capacity/leases, or prunes source history.

## Atomic capture and existing history

A forward migration adds a compact `scheduler_audit_reporting_deliveries` ledger
referencing retained audit IDs and a singleton reporting state row. An AFTER INSERT
trigger inserts one delivery intent in the same transaction as each new audit.
A failure rolls back the audit and its surrounding transition; it is never silently
ignored. Capture is unconditional after upgrade, even without an active reporter.
This intentional metadata write/storage cost avoids enablement races and is not
claimed to have zero overhead. Old audit writers remain SQL-compatible but their
database role must receive the new trigger-required ledger privileges before
upgraded writers resume. Use invoker privileges; no SECURITY DEFINER privilege escalation.

The migration takes a writer-conflicting audit-table lock before installing
capture and freezing the greatest committed old audit ID. It stores that frozen
upper bound and a zero initial historical cursor; it does not insert all historical
ledger rows in the migration. Existing writer transactions with audit inserts must
commit/abort before this boundary. Later inserts always run capture, regardless
of their identity allocation/commit order. A bounded backfill visits at most an
explicit 1–1000 rows plus one lookahead through the frozen old prefix, inserts
missing intents idempotently and advances its checkpoint atomically. It never
uses an advancing visible-ID cursor as the live delivery feed.

The migration preserves old records and scheduling data. New optional source/
destination audit columns describe configuration. Their new-row constraint may
be NOT VALID for old rows, whose newly added fields are necessarily NULL, avoiding
an unbounded validation scan during upgrade. New inserts/updates are still checked.
Applications own migration quiescence/lock/statement budgets; the audit writer
barrier is not a claim of an online zero-pause upgrade. SQL replay must preserve
the frozen bound, existing checkpoints, intents, leases and acknowledgements.

## Configuration and delivery

Bind one logical `AuditSourceId` and `AuditDestinationId` through a create-only,
authenticated-actor/reason command. Matching repeats are no-ops; conflicting values
are refused, and a real configuration creates one global audit/capture record.
These are bounded opaque logical names, not backend URLs or credential proof.
All backfill/claim/ack calls require the configured pair; unset or mismatched
identities fail. One ledger represents one logical destination. Applications may
fan out behind a durable idempotent sink; multiple independent subscriptions,
retarget/reset and receipt pruning are not silently provided.

Claim one unpublished, unleased/expired delivery under normal database-time and
row-lock fencing. Use a positive whole-microsecond lease no longer than the
existing structural 24-hour outbox ceiling. Increment a positive BIGINT generation
without wrap. Concurrent exporters use SKIP LOCKED; no claim result proves the
backlog drained (live claims or exhausted generations can remain). Read the
immutable audit body with a caller-chosen positive serialized bound up to 1 MiB;
refuse oversized/inconsistent data rather than skipping or acknowledging it.
Return the audit ID, generation and lease metadata, never a job execution token.

The application sink receives stable `(source identity, audit ID)` plus a versioned
record. It must idempotently compare repeated immutable content and refuse a
conflicting body under that key, not silently replace it. Sink acceptance must
mean durable reporting acceptance according to the application's sink contract.
A source/destination name is not sink authentication. Restore/fork/identity reuse
can conflict with previously exported data; applications own coordinated source/
destination restore and reconciliation, and must not reset receipts or retarget
by guessing. Conflict is a surfaced refusal, not proof of corrected history.

After sink acceptance, acknowledge only the current generation while its lease
is live. Same-generation committed acknowledgement may repeat without another
write; stale receipts never acknowledge a new claim. Sink failure, timeout,
cancellation, response loss or late acknowledgement can cause replay. Do not retry
the sink inside database transaction retries or claim exactly-once delivery.
Optional known-abort database retry must retain its original command/receipt and
preserve existing SQLSTATE rules; legacy constructors remain single-attempt.

## Version-one record and runtime bounds

The PostgreSQL adapter emits an explicit approved version-one JSON schema for
current audit columns, including action/actor/reason, exact global/partition/shared
user scope, job/user correlation and recorded before/after policy/repair/retention
values. No automatic `to_jsonb(entire_row)` exposure of future columns. Wide
integers are canonical decimal strings and timestamps preserve PostgreSQL
microseconds in a canonical UTC representation. JSON generation and byte checks
stay outside dependency-free core. Core carries bounded versioned UTF-8 bytes;
source adapters own schema correctness and sinks own version support.

The version-one allowlist is explicit in the adapter's
[`record_v1.sql`](../crates/wdrr-scheduler-postgres/src/audit_reporting/sql/record_v1.sql).
It emits a flat object containing numeric `schema_version: 1`, each current audit
column by its stored name, decimal-string BIGINTs, nullable strings and UTC
`YYYY-MM-DDTHH:MM:SS.ffffffZ` timestamps. Optional absent values remain JSON null.
Timestamps must be finite with years 0001–9999; other values refuse without claiming.
Session timezone/DateStyle do not change replay bytes. The SQL returns body length
but suppresses bodies above the caller cap before transferring them to the adapter.

The runtime performs bounded backfill and one claim/sink/ack opportunity per step.
Earlier backfill commits survive later delivery errors; no whole pass is replayed
as one database retry. Explicit record/backfill limits, lease, operation timeout,
busy/idle/retry delays and sink configuration have no deployment defaults.
Shutdown stops new work and finishes or times out the current attempt; dropped or
uncertain work retains durable replay. Missing/failing reporting cannot silently
become successful delivery, and exporter observations are not exact durable totals.
Source audit and compact delivery/history metadata remain retained indefinitely;
no default TTL, physical deletion, external-object erasure or audit pruning is added.

`AuditReportingSettings` requires one positive operation timeout shorter than its
lease and three positive delays. `AuditReporter::step` returns bounded backfill
and delivery observations; `run` applies the busy delay to a delivered record or
incomplete backfill, idle delay only to complete-backfill/no-claim observations,
and retry delay to unavailable/timeout or lost-lease results. Identity, corruption,
size, sink conflict and version refusals return for application intervention.
False shutdown notifications do not shorten polling delays. Fixed optional
reporting run/step spans contain no fields; existing six runtime metric labels
stay unchanged. Durable sink replay and application hosting remain separate checks.

## Acceptance checklist

- [x] Generic bounded core identities/records/receipts/ports and public consumer
  tests, preserving the empty normal core dependency tree.
- [x] Forward replay-safe schema, atomic new-audit capture, frozen bounded backfill
  and writer privilege/upgrade contract with real PostgreSQL tests.
- [x] Audited create-only binding, bounded claim/body/ack, stale/expired/generation
  and identity refusals, optional known-abort retries and concurrency/replay tests.
- [x] Explicit runtime/sink integration and stopped/timeout/error/response-loss
  behavior, with a real idempotent reporting-store fixture.
- [x] Runnable application example and runbooks for sink access, migration,
  failure/replay/restore, plus default/all-feature/CI/dependency evidence.

## Foundation evidence

Core contracts (`7cc3b78`) pass five public-consumer checks and retain an empty
normal dependency tree. Capture schema (`0d36f07`) passes six real PostgreSQL
fixtures for upgrade/replay, writer barrier, late repeatable-read insertion,
reverse commit order, rollback, catalog constraints and restricted writer grants.
Binding/backfill (`2b63ee9`) passes four writer fixtures with concurrent callers,
identity refusals, empty history, bounded lookahead, receipt preservation and
injected known-abort/nonretryable failures. Backfill changes no scheduling data.
Targeted Clippy and commit format/Clippy hooks pass.

Eight representative schema, audit-scope, provisioning, shared-rate, retention and
completion regressions pass. An earlier completion run failed at second attempt
start during concurrent compilation; the diagnostic assertion now includes its
actual refusal (`06ae40e`). The failure did not recur in the eight-test rerun;
its original cause remains unconfirmed. No load or full database suite is claimed.
At that foundation commit, claim/body/ack, sink delivery, runtime integration and
operating evidence remained open; later source/runtime evidence follows below.

Source delivery (`ee1de0d`) and runtime orchestration (`f84e1cc`) now extend that
foundation. All seventeen reporting PostgreSQL tests pass together: the six schema
and four writer fixtures above plus seven delivery fixtures. Delivery coverage
includes exact SQL byte suppression, UTF-8 bounds, canonical/allowlisted JSON,
timezone-independent replay, generation/expiry/identity refusals, SKIP LOCKED,
late lower-ID commits and independent claim/ack retry rollback. Eight runtime
orchestration tests pass with default and all features. The all-feature privacy
capture and eight existing telemetry tests pass, preserving six metric labels.
PostgreSQL all-target Clippy, targeted all-feature runtime Clippy and commit hooks
pass. The generic runner's sink remains an application port: a real idempotent
store fixture, runnable application, operating/CI evidence and final workspace
verification were still required at those commits. Later completion evidence follows.

## Completed reference evidence

The separate application sink and five real dual-store fixtures (`ca6e089`) now
prove insert-or-compare durable acceptance, unchanged duplicate tuples, exact
metadata/body conflicts, INSERT/SELECT-only runtime access, and no held source
writer locks during sink calls. Actual frozen pre-upgrade history backfills with
one-record passes; progress survives a post-commit sink refusal. A failed source
ack, requested shutdown timeout and aborted task all replay accepted records
without overwriting them. Source audit/scheduling state remains unchanged.
Post-commit response loss is modeled after a real commit, not a physical network
partition or database failover.

The runnable command (`ab492ae`) and independent CI workflow (`1b8e510`) implement
explicit migrate/init/configure/once/run modes with bounded pools/operations and
SIGINT/Unix SIGTERM drain. The [reference runbook](../examples/audit-reporting/README.md)
covers independent role grants, sensitive audit access, migration, unknown outcomes,
replay and coordinated restore/fork identity. The exact CI command
`python3 scripts/check-audit-reporting.py --docker` passed locally: two isolated
stores, repeated setup/binding, actual one-step/continuous delivery, SIGTERM,
specific sanitized refusals, immutable conflict and owned-resource cleanup.
The dual-store nextest override reserves two slots per fixture.

On `1b8e510`, workspace all-target/all-feature check and Clippy, formatting, eight
workspace doctests and the empty normal core dependency tree pass. The final
all-feature runtime selection passes all 22 tests (eight reporting orchestration,
five dual-store, eight SDK and one tracing privacy). Earlier default reporting
and seventeen source PostgreSQL checks are recorded above. Workflow/TOML/Python
parsing and changed documentation links pass. The normal library graph adds no
sink, signal client or exporter dependency; application signal support is dev-only.
No hosted CI, whole-project final acceptance, load run or production deployment is
claimed. M5.06 reference implementation is present; the main goal remains open.

## Consequences and sources

This fulfills reporting through a separate application-owned store without
letting reporting reads/mutations become scheduler authority or relying on audit
sequence commit order. Capture adds one compact metadata row per audit and a
migration-time writer barrier; representative overhead/storage acceptance stays
in the later load phase under 0094. No production workload, export-lag SLO or sink
retention/authentication policy is invented. Broader main/hosting/control and
application deployment acceptance remain tracked separately.

PostgreSQL documents [sequence visibility](https://www.postgresql.org/docs/18/functions-sequence.html),
[table lock conflicts](https://www.postgresql.org/docs/18/explicit-locking.html),
and [transactional trigger behavior](https://www.postgresql.org/docs/18/trigger-definition.html).
Related: [retained history](0084-bounded-payload-retention.md),
[writer retry coverage](0101-audited-repair-transaction-retry.md),
[active design](0002-wdrr-scheduler-design.md),
[main inventory](implementation-status.md).
