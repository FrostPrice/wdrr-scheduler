# WDRR Scheduler agent guide

This is the entry point for coding agents working in this public repository.
Read the relevant guide under [`.github/agent-guides/`](.github/agent-guides/README.md)
before changing code or design. Start with the
[ordered documentation index](docs/README.md) to find the active WDRR design,
architecture decisions, and milestone plan.

## Current state and authority

Delivery is library-only under [decision 0109](docs/0109-library-delivery-scope.md).
Do not add standalone application hosts, deployment assets or PgBouncer/orchestrator
configuration as completion requirements. Applications own those integrations;
library correctness and regression verification remain required.

The workspace has typed Rust core contracts, PostgreSQL admission and
provisioning adapters, fenced ring preparation, claim and attempt start,
durable lifecycle transitions, a continuous outbox publisher runtime, a
sequential partition claim and worker runner, and a continuous bounded
recovery runner, including insufficient retry-window failure, plus an audited
user queue hold and release adapter. Cancellation terminalizes an unstarted
lease immediately while started leases retain the request-and-recovery path.
Live started workers can acknowledge requested cancellation after a
non-success result; confirmed success remains success.
Read-only bounded checks compare stored queue, partition, and global capacity
state with active jobs. Audited bounded repair corrects one partition's
counters or global pending capacity under normal writer locks. Audited bounded
queue repair corrects the FIFO head and pending count together under partition
and queue locks.
Application-issued expiry targets one job or a bounded pass of due unleased
work within one partition, with transactional caller audit identity.
Audited controls now pause/resume active or paused partitions and update queue
weights within current limits while preserving earned WDRR credit and leases.
Read-only job inspection now exposes lifecycle and lease metadata. Bounded
per-job delivery pages expose outbox publication and claim metadata without
payload bodies or mutation tokens.
Global unpublished outbox pages and bounded oldest-prefix health observations
now expose backlog state with explicit sample completeness.
Due retry-wait heads now resume through fenced preparation and claim after
their delay. Queue dispatch snapshots combine head, capacity, and shared-rate
blockers in one read-only observation without authorizing execution.
Provider start-rate updates now version and audit conservative next-slot
changes using a durable last-start anchor, with read-only policy inspection
and compatibility tracking for legacy start writers.
Audited drain/resume now blocks new admission while accepted FIFO work continues.
Versioned provider concurrency changes preserve existing reservations above a
decreased ceiling and block new claims until capacity is available.
Audited unstarted-cap updates now refuse busy decreases and values above current
concurrency. Claims enforce the smaller of caller and durable caps, allowing
compatible writers to retain conservative older configuration after updates.
Read-only partition health now combines stored capacity, mode, policy versions,
rate slot, and coordinator observations. Bounded active-queue pages include held
queues and leased/retry heads without changing scheduling state. Neither read
establishes execution authority, reconciliation, or completed-drain proof.
An audited retry-wake adapter now makes one future retry head due using its
observed lifecycle version, preserving FIFO, attempts, credit, rates, and gates.
It refuses stale, leased/terminal, cancelled, non-head, and expired work.
The optional management crate now exposes authenticated partition health, bounded
active queues, queue dispatch diagnostics, and seven audited desired-state
controls through Axum and OpenAPI. Applications supply credential verification,
operation/target authorization, adapters, and hosting. Opt-in job and delivery
inspection applies partition/user/job predicates in PostgreSQL and exact job
authorization before reads. Delivery pages use bounded version continuation with
one lookahead; known empty history differs from absent/wrong-scope jobs. An opt-in
HTTP retry-wake command now requires exact job authorization and an observed
lifecycle version, revalidates scope under writer locks, and audits the
authenticated actor. It preserves FIFO, credit, counters, rates, leases, and
held/paused gates. A separate opt-in lifecycle constructor now adds scoped
cancellation and expiry with independent exact-target permissions and application
terminal events/limits. Scope is revalidated in PostgreSQL under normal writer
locks. Cancellation terminalizes unstarted work or requests started cancellation;
expiry refuses leased or not-due work. Both audit authenticated actors and repeat
without additional events. A separate outbox router now exposes global bounded
unpublished pages and health with its own global authorizer and separate read
permissions. Paired timestamp/ID cursors preserve microseconds; full-page hints
may lead to empty pages. Health states sample completeness and never grants
publication authority. Separate reconciliation constructors now expose bounded
queue/partition checks and explicitly enabled audited repairs. Each operation
requires exact-scope permission before parsing. Incomplete observations include
lookahead and use null exact-match flags. Repairs recount under writer locks,
audit authenticated actors and actual corrections, and refuse incomplete or
over-policy counts. No-op repairs add no audit; these constructors exclude global capacity repair.
A separate global capacity HTTP extension now exposes bounded checks and explicitly
enabled audited repair with independent global permissions through its own
capacity authorizer. Partition/job and outbox permissions do not imply access.
Incomplete checks include lookahead with null exact matches. Repair recounts
under the singleton writer lock, audits authenticated actors and actual changes,
and preserves other scheduling state. Repeats add no audit; incomplete or
over-policy counts are refused. The required library control surface is enumerated
in decision 0110; unspecified additional commands are not completion requirements.
Operational metrics are described below.
Management HTTP DTOs and shared Utoipa/Axum registrations now generate OpenAPI
3.1. The JSON spec and local collection are generated artifacts with CI drift
checks; optional documentation profiles match the fifteen router constructors.
Bounded partition eligibility diagnostics now classify an active ring prefix
with shared queue blocker rules, independent exact-partition HTTP permission,
and one statement snapshot. Lookahead is not classified; incomplete counts and
oldest readiness describe only the sample. Readiness age is not continuously
eligible time. Operator runbooks cover supported diagnosis/recovery and
application-owned hosting/restore boundaries.
An opt-in global metrics router now exports bounded Prometheus observations with
fixed deployment aliases and explicit eligibility/outbox sample completeness.
Independent global metrics authorization precedes validation/storage; existing
grants do not imply access. Core recovery observations and additive runtime entry
points feed local saturating counters of returned results, not exact durable
totals or liveness. Scrapes emit no partial results on failure and omit absent
ages. Fixture recovery drills cover takeover, stalled workers, uncertain handler-budget
exhaustion, recovery timeout/shutdown, publisher retry, and read-only scrapes.
The default-disabled runtime tracing feature adds fixed-name async spans with
only pool lane count as a dynamic field. Applications own subscribers/exporters;
arguments, identities, tokens, payloads and error bodies are skipped. Span lifetime
includes awaits and does not establish provider latency or liveness.
Separate shared user-rate HTTP constructors now expose exact namespace/tenant/provider
user policy inspection and explicitly enabled audited setters. Independent
UserRateAuthorizer permissions receive the typed shared key; partition and global
grants imply no access. Old policy versions fence unstarted claims for decline and
redispatch. Read-only constructors exclude writes. Live fixture workflows verify exact-key inspect/update/repeat, independent grants,
body boundaries and authenticated audit under decision 0102.
Applications own provider-client timeouts, interpretation, and idempotency.
ExecutionTiming::handler_timeout is the generic outer handler-future budget,
not provider transport policy. Caught application timeouts return generic outcomes;
missing handler results preserve started leases for safe recovery. The pre-release
Rust accessor/error variant use handler naming; durable budgets and timing rules
remain unchanged.
Core RetryBackoff now supplies explicit capped exponential equal-jitter delays.
The opt-in runtime BackoffDecisions adapter delegates event encoding while
replacing only live retry-delay selection with application-owned jitter samples.
Budgets, cancellation, deadlines and recovery delays retain their existing
validation and ownership; no RNG or deployment defaults are installed.
PostgreSQL admission, coordinator acquire/renew, ring preparation, claim and
attempt start now
offer explicit bounded transaction-conflict retry.
Only known-abort SQLSTATE 40001/40P01 qualifies; legacy construction, public errors
and unknown-commit handling are preserved. Applications choose total attempts,
backoff and jitter. Claim retries keep original candidates/fences/tokens and
preparation retries keep visit budgets; all reload durable state. Start retries
commit one marker/rate pair before handler authorization. Decline retries release,
refund and audit atomically once. Lease-renewal retries retain the stored maximum
lifetime and recheck token/expiry. Terminal success/failure/started-cancellation
completion now retries known aborts with original events and one atomic receipt.
Live retry keeps original budgets/delay and FIFO/quotas/rates, using fresh database
readiness with one permit release/audit. Other lifecycle/control/maintenance/
publication await separate integration; handler timeout does not bound database retry waits.
Opt-in runner/pool wake hints now use bounded read-only PostgreSQL advice and
monotonic waits capped by the original polling deadline, including hint-read time.
Prompt continuations remain prompt; only an existing configured continuation pause
can be shortened. Incomplete/error hints retain polling. Hint reads hold no writer
transaction or local dispatch mutex; every job still requires normal fencing.
The optional cache member now defines exact typed read projections, source
composition, bounded exact-key codecs and bounded L1 caching under decisions
0104/0105. Serialization/hash, timer and opt-in Redis
dependencies stay isolated from core. Its candidate view is provisional and never
replaces fenced traversal. L1 expiry, version-floor fallback and bounded refresh
are implemented, along with opt-in exact-key Redis storage and L1/L2 fallback.
Redis reads bound bodies before transfer and promotion preserves remaining expiry.
An explicit cached wake wrapper preserves original database timestamps and 0103
polling limits. Real PostgreSQL/Redis fixtures verify source rebuild, state
preservation, stale-advice refusal and continuous runner/pool polling under loss.
No existing constructor installs cache.
The optional runtime telemetry layer now records local span lifetimes for six
fixed operations through an application-supplied Meter and explicit validated buckets.
Handler, outbox dispatch and retention pass spans preserve async timing/privacy.
No subscriber/exporter is installed by libraries, and closed spans are not durable
success counts or provider latency. The 0106 application example now exports
stdout or OTLP metrics/traces with explicit budgets and teardown. A pinned local
Collector/Prometheus/Grafana reference validates actual counts, buckets, labels,
traces and both dashboards. Exporters remain dev/example-only. Existing authenticated
management metrics are configured separately and retain their bounded semantics.
The 0107 reporting foundation now defines bounded core delivery/sink ports and
captures each new audit into a separate metadata ledger atomically. A transactional
migration writer barrier freezes old history for bounded backfill; replay
preserves progress and receipts. Capture is invoker-only and requires explicit
writer grants before resume. Source audit remains retained, and no job authority
is added. Create-only source/destination binding audits the authenticated caller,
and bounded backfill advances its frozen checkpoint atomically while preserving
receipts. Claim now returns one bounded version-one allowlisted JSON record under
a database-time generation lease. Acknowledgement refuses expired/stale receipts
and repeats committed receipts without another write. All source writes offer
explicit known-abort retries. A generic bounded runtime reporter now composes
backfill/claim/sink/ack with explicit polling and timeout settings and drains one
step on shutdown. A separate application reference sink now demonstrates durable
PostgreSQL acceptance, immutable duplicate comparison and least-privilege writes.
Real dual-store fixtures cover replay after uncertain acceptance, failed source
ack, shutdown/timeout/task abort and conflicts without changing source scheduling
state. A standalone trusted-operator command now explicitly migrates/configures
the source, initializes the sink, runs one step or exports continuously with
bounded pools/timeouts and SIGINT/SIGTERM drain. The application owns role grants
and authorization. A disposable two-store command validator now verifies setup,
binding, actual delivery, SIGTERM drain, sanitized refusals and immutable conflicts;
CI runs it independently. Deployment acceptance remains application-owned.
Runtime validation, authorization, and PostgreSQL correctness remain authoritative.
Do not present a design proposal as current behavior. `docs/archive/`
contains historical material and is not an implementation source.

Follow platform and user instructions first. For repository work, use this file
for routing and the guides for working conventions. Use the active design for
the intended behavior and the current code/tests for what exists today. If
code and design disagree, report the discrepancy and handle it in the scope of
the current task; do not silently treat either as already correct.

Job quarantine/sideline and successor release are optional future enhancements
under decision 0083, only if needed. Retention is required; decision 0084 now
implements opt-in bounded terminal
payload and published-body scrubbing with separate application-configured windows.
Job identity, lifecycle/delivery metadata and audit remain indefinitely; SHA-256
content comparison preserves admission retries after payload scrubbing. Active/
leased work, unpublished intent and scheduling state are preserved. Upgrade
admission readers before enabling maintenance. No default TTL, physical deletion,
audit pruning or external-object erasure is provided. Representative maintenance
load/storage validation remains required. Existing queue hold/release,
cancellation, expiry and durability remain required.

Decision 0094 records the user's sequencing: finish main implementation and
functional verification first; run load testing and workload/performance/storage
acceptance later. Preserve load fixtures and explicitly record exclusions from
current functional runs. This is not production acceptance or a runtime change.

## Task routing

| Work | Read before changing it |
| --- | --- |
| Any Rust implementation or public API | [Implementation guide](.github/agent-guides/implementation.md), active design, current milestone |
| Crate layout or Cargo workspace changes | [Workspace evolution guide](.github/agent-guides/workspace.md), implementation guide, active design |
| PostgreSQL schema migrations | [Migration guide](.github/agent-guides/migrations.md), implementation guide, [decision 0021](docs/0021-postgres-admission-schema.md) |
| WDRR selection, PostgreSQL state, rate, leases, workers, or lifecycle | [Correctness guide](.github/agent-guides/correctness.md), active design |
| Tests, benchmarks, load work, or local checks | [Verification guide](.github/agent-guides/verification.md), relevant behavior guide |
| Documentation or architecture decisions | Active design, architecture decisions, milestone plan, then relevant guide |
| Branches, pull requests, milestone integration, or releases | [Branching and release guide](.github/agent-guides/branching.md), [decision 0004](docs/0004-branching-and-release-strategy.md) |

## Repository rules

- Keep the core generic. Application names, provider names, identities,
  payload formats, and business outcomes belong behind explicit interfaces.
- PostgreSQL owns durable queue, WDRR, rate, quota, lease, and lifecycle state.
  L1 memory and Redis may accelerate reads or wake-ups, but cannot decide
  scheduling correctness.
- Every application replica shares the same partition and user-rate state.
  Claims require a current coordinator fence; job completion requires its
  current lease token. External provider calls occur outside transactions.
- Preserve per-user/provider FIFO, bounded deficit, admission idempotency,
  business deadlines, and transactional outbox transitions. Do not promise
  exactly once external execution.
- Implement only the milestone in scope. Optional sharding and transport
  adapters must not quietly change the strict WDRR contract.
- Use a branch for a capability package spanning related implementation outcomes,
  with an explicit acceptance checklist and multiple small,
  coherent Conventional Commits as needed. Keep each commit buildable and
  review its staged diff. Inspect the latest comparable capability commits and
  follow their contract, implementation with Rust tests, live API workflow, and
  milestone commit boundaries when those layers change. See the branching guide
  for the format and history-rewrite rules. Related outcomes may extend the
  current unmerged branch and its checklist; completing one adapter or HTTP
  extension does not require another branch or merge. Do not push without
  authorization.
- Treat this as a public repository: do not add customer names, internal host
  or service names, real traffic figures, credentials, personal data, or
  private architecture details to code, tests, examples, logs, or docs. Use
  synthetic examples and generic provider names.
- When a repository convention changes, update the relevant guide and active
  design in the same change. Record major decision changes in a new numbered
  document and update the index. Keep tool-specific instruction files as pointers.
