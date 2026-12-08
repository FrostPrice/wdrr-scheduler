# Documentation index

Documents use a repository-wide, four-digit sequence. `0000` is the
pre-baseline archived proposal; `0001`–`0003` establish the current public
baseline in reading order. New decision or design documents take the next
unused number when created. Numbers are never reused or changed.

| ID | Document | Status | Purpose |
| --- | --- | --- | --- |
| 0000 | [PostgreSQL fair queue proposal](archive/0000-postgres-fair-queue-scheduler-design.md) | Archived | Historical context only; not an implementation contract |
| 0001 | [Architecture decisions](0001-architecture-decisions.md) | Active baseline | Agreed system boundaries and lifecycle policy |
| 0002 | [WDRR scheduler design](0002-wdrr-scheduler-design.md) | Active design | Implemented library contract; application profiles and deferred load validation remain external |
| 0003 | [Implementation plan](0003-implementation-plan.md) | Active roadmap | Milestones, exit criteria, and delivery order |
| 0004 | [Branching and release strategy](0004-branching-and-release-strategy.md) | Accepted | How milestone work reaches `main` and release tags |
| 0005 | [Initial core contract choices](0005-core-contracts.md) | Accepted | Typed IDs, positive cost/weight, linear quantum, and versioned job input |
| 0006 | [Fence and retry value contracts](0006-fence-and-retry-contracts.md) | Accepted | Bounded coordinator fence and retry attempt budget |
| 0007 | [Application handler boundary](0007-application-handler-boundary.md) | Accepted; amended by 0019 | Async handler port and separation of external results from durable outcomes |
| 0008 | [Outbox publisher boundary](0008-outbox-publisher-boundary.md) | Accepted | Transport-neutral delivery envelope and publisher port |
| 0009 | [Outbox body limit contract](0009-outbox-body-limit-contract.md) | Accepted | Configurable size check for new durable events |
| 0010 | [Execution timing contract](0010-execution-timing-contract.md) | Accepted | Structural handler execution budget and job-lease timing bounds |
| 0011 | [Admission repository boundary](0011-admission-repository-boundary.md) | Accepted | Idempotent admission outcomes and uncertain-commit retry contract |
| 0012 | [Strict WDRR eligibility proposal](0012-strict-wdrr-eligibility-proposal.md) | Superseded by 0013 | Historical proposal; not an implementation contract |
| 0013 | [Work-conserving provider flow](0013-work-conserving-provider-flow.md) | Accepted | Isolation of blocked users, smooth provider starts, bounded preparation |
| 0014 | [Provider start rate and concurrency](0014-provider-rate-and-concurrency.md) | Accepted | Independent provider ceilings and attempt-start rate authorization |
| 0015 | [Provider limits value contract](0015-provider-limits-value-contract.md) | Accepted | Positive independent limits with conservative interval normalization |
| 0016 | [User start-rate value contract](0016-user-rate-limit-value-contract.md) | Accepted | Scoped user-rate value with shared interval normalization |
| 0017 | [Bounded claim-to-attempt handoff](0017-unstarted-lease-handoff-proposal.md) | Accepted policy; numeric ranges open | Provider dispatch lane, prestart capacity, release/refund, and claim-order fairness |
| 0018 | [Unstarted handoff limits value contract](0018-handoff-limits-value-contract.md) | Accepted | Structural cap and timing checks without runtime enforcement |
| 0019 | [Claim and started-attempt boundary](0019-claim-and-attempt-boundary-contract.md) | Accepted | Separate prestart claim from post-marker handler input |
| 0020 | [Pure strict-WDRR credit decisions](0020-pure-wdrr-decision-engine.md) | Accepted policy slice | Queue-local credit transitions and deterministic reference ring tests |
| 0021 | [PostgreSQL admission schema and transaction](0021-postgres-admission-schema.md) | Accepted implementation slice | Versioned schema, globally unique job IDs, exact pending quotas, and idempotent admission |
| 0022 | [Read-only partition and user-queue inspection](0022-read-only-inspection.md) | Accepted implementation slice | Bounded partition pages and durable user-queue head inspection |
| 0023 | [Cargo workspace boundaries](0023-cargo-workspace-boundaries.md) | Accepted initial split; expanded by 0043 | Virtual workspace with core and PostgreSQL crates |
| 0024 | [Create-only partition policy provisioning](0024-partition-policy-provisioning.md) | Accepted implementation slice | Validated initial policy, idempotent creation, and transactional audit |
| 0025 | [Audited global capacity provisioning](0025-global-capacity-provisioning.md) | Accepted implementation slice | Global audit scope, validated capacity creation, and idempotent retries |
| 0026 | [PostgreSQL partition coordinator lease](0026-postgres-coordinator-lease.md) | Accepted implementation slice | Partition lease acquisition, renewal, and monotonic fencing |
| 0027 | [Fenced PostgreSQL ring preparation](0027-fenced-ring-preparation.md) | Accepted implementation slice | Bounded durable WDRR visits and scoped ring-position index |
| 0028 | [Fenced PostgreSQL claim](0028-fenced-postgres-claim.md) | Accepted implementation slice | Revalidated candidate debit, capacity reservation, and unstarted job lease |
| 0029 | [Fenced PostgreSQL attempt start](0029-fenced-attempt-start.md) | Accepted implementation slice | Lease and policy recheck, atomic start-rate charges, and attempt marker |
| 0030 | [Prompt prestart decline](0030-prestart-decline.md) | Accepted implementation slice | Once-only unstarted release and bounded WDRR credit refund |
| 0031 | [Expired unstarted handoff recovery](0031-unstarted-handoff-recovery.md) | Accepted implementation slice | Bounded expiry scan and once-only fenced release |
| 0032 | [Bounded post-start lease renewal](0032-post-start-lease-renewal.md) | Accepted implementation slice | Persisted maximum lifetime and token-fenced renewal after attempt start |
| 0033 | [Successful completion and transactional outbox](0033-success-completion-outbox.md) | Accepted implementation slice | Fenced success, FIFO and counters, deterministic outbox event |
| 0034 | [Terminal failure completion](0034-terminal-failure-completion.md) | Accepted implementation slice | Fenced terminal failure sharing the FIFO, counter, and outbox transaction |
| 0035 | [Fenced outbox publication](0035-fenced-outbox-publication.md) | Accepted implementation slice | Durable one-event claim, application publication, and generation-fenced acknowledgement |
| 0036 | [Unleased job expiry](0036-unleased-expiry.md) | Accepted implementation slice | Bounded expiry of due pending and retry-wait jobs with FIFO, counters, and outbox |
| 0037 | [Expired started-lease retry recovery](0037-started-lease-retry-recovery.md) | Accepted implementation slice | Bounded retry of expired started leases with token fencing and once-only permit release |
| 0038 | [Exhausted started-lease recovery](0038-exhausted-started-lease-recovery.md) | Accepted implementation slice | Bounded terminal recovery of expired attempts with exhausted budget and atomic outbox |
| 0039 | [Leased business-deadline expiry](0039-leased-deadline-expiry.md) | Accepted implementation slice | Bounded terminal expiry after both business deadline and worker lease, with exact reservations and outbox |
| 0040 | [Application cancellation request](0040-application-cancellation-request.md) | Accepted implementation slice | Idempotent unleased terminal cancellation and durable leased request |
| 0041 | [Leased cancellation recovery](0041-leased-cancellation-recovery.md) | Accepted implementation slice | Bounded terminal recovery after a requested worker lease expires |
| 0042 | [Worker retry after a started attempt](0042-worker-retry.md) | Accepted implementation slice | Fenced live retry with once-only permit release and preserved FIFO head |
| 0043 | [Continuous outbox publisher runtime](0043-outbox-runner.md) | Accepted implementation slice | Stoppable polling loop with bounded dispatch and retry delays in a runtime crate |
| 0044 | [Single-claim worker execution](0044-claimed-job-execution.md) | Accepted implementation slice | Fenced handoff to the handler with timeout, retry, completion, and cancellation-safe decline |
| 0045 | [Bounded partition dispatch step](0045-partition-dispatch-step.md) | Accepted implementation slice | One fenced coordinator, ring, and claim opportunity with explicit continuation |
| 0046 | [Sequential partition runner](0046-sequential-partition-runner.md) | Accepted implementation slice | Stoppable single-worker lane for continuous fenced claim and execution |
| 0047 | [Continuous bounded lifecycle recovery](0047-continuous-recovery-runner.md) | Accepted implementation slice | Stoppable loop over existing fenced recovery and expiry adapters |
| 0048 | [Insufficient retry-window recovery](0048-insufficient-retry-window-recovery.md) | Accepted implementation slice | Fenced terminal failure when a retry delay cannot fit before the deadline |
| 0049 | [Audited user queue hold](0049-audited-user-queue-hold.md) | Accepted implementation slice | Idempotent hold and release of one user FIFO with transactional audit |
| 0050 | [Prompt cancellation before attempt start](0050-prompt-unstarted-cancellation.md) | Accepted implementation slice | Immediate terminal cancellation of an unstarted lease with exact reservation release |
| 0051 | [Started cancellation acknowledgement](0051-started-cancellation-acknowledgement.md) | Accepted implementation slice | Fenced worker acknowledgement after non-success and confirmed-success precedence |
| 0052 | [Bounded user-queue reconciliation](0052-bounded-queue-reconciliation.md) | Accepted implementation slice | Read-only, capped comparison of stored FIFO head and pending count with active jobs |
| 0053 | [Scoped FIFO head repair](0053-scoped-fifo-head-repair.md) | Accepted implementation slice | Audited correction of one queue head after exact bounded verification |
| 0054 | [Shutdown after a fenced claim](0054-shutdown-after-claim.md) | Accepted implementation slice | Decline a returned unstarted claim when shutdown is observed before worker execution |
| 0055 | [Bounded partition counter reconciliation](0055-bounded-partition-reconciliation.md) | Accepted implementation slice | Read-only capped comparison of one partition's pending and lease counters with active jobs |
| 0056 | [Bounded global capacity reconciliation](0056-bounded-global-capacity-reconciliation.md) | Accepted implementation slice | Read-only capped comparison of global pending capacity with active jobs |
| 0057 | [Audited scoped counter repair](0057-scoped-counter-repair.md) | Accepted implementation slice | Locked bounded recount and audited correction of partition counters or global pending capacity |
| 0058 | [Atomic user-queue repair](0058-atomic-user-queue-repair.md) | Accepted implementation slice | Audited bounded correction of one queue pending count and FIFO head together |
| 0059 | [Application and partition expiry](0059-application-and-partition-expiry.md) | Accepted implementation slice | Idempotent per-job and bounded per-partition expiry with caller audit identity |
| 0060 | [Audited pause and weight controls](0060-audited-pause-and-weight-controls.md) | Accepted adapter slice | Partition pause/resume and queue weight updates with atomic before/after audit |
| 0061 | [Job and delivery inspection](0061-job-and-delivery-inspection.md) | Accepted adapter slice | Read-only lifecycle/lease snapshots and bounded per-job delivery metadata |
| 0062 | [Bounded outbox backlog diagnostics](0062-bounded-outbox-backlog-diagnostics.md) | Accepted adapter slice | Global unpublished pages and capped health observations with explicit completeness |
| 0063 | [Due retry resumption](0063-due-retry-resumption.md) | Accepted correctness fix | Prepare and claim due retry-wait heads without manual state promotion |
| 0064 | [Queue dispatch diagnostics](0064-queue-dispatch-diagnostics.md) | Accepted adapter slice | One-statement queue, capacity, head timing, and shared-rate blocker observations |
| 0065 | [Audited provider start-rate updates](0065-audited-provider-rate-updates.md) | Accepted implementation slice | Versioned interval changes, conservative next-slot bounds, last-start tracking, and read-only inspection |
| 0066 | [Capability branch scope](0066-capability-branch-scope.md) | Accepted | Larger capability packages with related outcomes and small buildable commits |
| 0067 | [Partition operational controls](0067-partition-operational-controls.md) | Accepted | Audited drain/resume and non-revoking provider concurrency changes |
| 0068 | [Audited unstarted capacity control](0068-unstarted-capacity-control.md) | Accepted implementation slice | Versioned handoff-cap updates and conservative caller/stored claim bounds |
| 0069 | [Partition operational diagnostics](0069-partition-operational-diagnostics.md) | Accepted implementation slice | Point health observations and bounded active-queue pages |
| 0070 | [Audited retry wake](0070-audited-retry-wake.md) | Accepted implementation slice | Version-conditional, audited readiness override for one scheduled retry |
| 0071 | [Partition management HTTP API](0071-partition-management-http-api.md) | Implemented initial slice | Application-authorized Axum partition reads and audited controls with OpenAPI and live contract checks |
| 0072 | [Scoped job management inspection](0072-scoped-job-management-inspection.md) | Implemented slice | Scope-constrained job and delivery HTTP diagnostics with bounded continuation |
| 0073 | [Scoped retry wake over HTTP](0073-scoped-retry-wake-http.md) | Implemented slice | Exact-target, version-conditional retry readiness override with authenticated audit |
| 0074 | [Code-generated management OpenAPI](0074-code-generated-management-openapi.md) | Implemented migration | Typed HTTP DTOs and shared route/schema generation with deterministic OpenAPI 3.1 export |

| 0075 | [Scoped cancellation and expiry over HTTP](0075-scoped-cancellation-and-expiry-http.md) | Implemented slice | Opt-in exact-target lifecycle commands with scoped transactions and application-owned events |

| 0076 | [Global outbox HTTP diagnostics](0076-global-outbox-http-diagnostics.md) | Implemented slice | Separately authorized bounded global backlog pages and health observations |

| 0077 | [Scoped reconciliation and repair over HTTP](0077-scoped-reconciliation-and-repair-http.md) | Implemented slice | Opt-in bounded queue/partition checks and audited repairs |

| 0078 | [Global capacity reconciliation and repair over HTTP](0078-global-capacity-reconciliation-http.md) | Implemented slice | Separately authorized global bounded checks and audited repair |

| 0079 | [Bounded partition eligibility diagnostics](0079-bounded-partition-eligibility-diagnostics.md) | Implemented slice | Aggregate blockers, sampled readiness age, HTTP, and recovery guidance |

| 0080 | [Operational metrics and recovery drills](0080-operational-metrics-and-recovery-drills.md) | Implemented slice | Bounded Prometheus observations, local recovery counters, and reproducible fault drills |

| 0081 | [Application timeouts and handler budget](0081-application-timeouts-and-handler-budget.md) | Implemented clarification | Application-owned provider timeouts and explicit generic handler execution budget |

| 0082 | [Optional quarantine and retention](0082-optional-quarantine-and-retention.md) | Amended by 0083 | Initial deferral; quarantine remains optional, retention restored as required work |

| 0083 | [Required retention, optional quarantine](0083-required-retention-optional-quarantine.md) | Accepted scope correction | Required safe storage cleanup, independently of optional job quarantine/release |

| 0084 | [Bounded payload retention](0084-bounded-payload-retention.md) | Implemented slice | Opt-in bounded terminal/published payload scrubbing with retained idempotency and history |

| 0085 | [Durable WDRR dispatch validation](0085-durable-dispatch-validation.md) | Implemented validation slice | Independent oracle, durable FIFO/credit, blockers, fencing, rates and synthetic dispatch measurements |

| 0086 | [Concurrent resilience drills](0086-concurrent-resilience-drills.md) | Implemented validation | Concurrent worker loss, coordinator takeover and scoped writer connection interruption |

| 0087 | [Main implementation completion](0087-main-implementation-completion.md) | Library verified | Completed library checklist; load/application acceptance remains separate |

| 0088 | [Opt-in runtime tracing](0088-runtime-tracing.md) | Implemented | Application-owned subscribers and identity-free async runtime spans |

| 0089 | [Bounded jittered retry backoff](0089-jittered-retry-backoff.md) | Implemented | Pure capped delay policy and opt-in live-worker decisions adapter |

| 0090 | [Bounded admission transaction-conflict retry](0090-bounded-admission-transaction-retry.md) | Implemented | Known-abort SQLSTATE classification and explicit admission retries |

| 0091 | [Fenced dispatch transaction-conflict retry](0091-fenced-dispatch-transaction-retry.md) | Implemented | Explicit known-abort retries for coordinator, preparation and claim |

| 0092 | [Worker handoff transaction-conflict retry](0092-worker-handoff-transaction-retry.md) | Implemented | Explicit known-abort retry for start, decline and renewal |

| 0093 | [Worker outcome transaction-conflict retry](0093-worker-outcome-transaction-retry.md) | Implemented | Explicit known-abort retry for terminal outcomes and live retry scheduling |

| 0094 | [Main implementation before load validation](0094-main-implementation-before-load-validation.md) | Accepted | User-directed deferral of load execution and performance acceptance |

| 0095 | [Application lifecycle transaction-conflict retry](0095-application-lifecycle-transaction-retry.md) | Implemented | Explicit per-command cancellation and per-candidate expiry retries |

| 0096 | [Lifecycle recovery transaction-conflict retry](0096-lifecycle-recovery-transaction-retry.md) | Implemented | Explicit per-candidate handoff, retry and terminal recovery retries |

| 0097 | [Publication and retention transaction-conflict retry](0097-publication-retention-transaction-retry.md) | Implemented | Independent outbox writes and atomic bounded retention pass retries |

| 0098 | [Queue and partition mode control transaction-conflict retry](0098-queue-mode-control-transaction-retry.md) | Implemented | Explicit desired-state hold, weight, pause and drain retries |

| 0099 | [Provider policy transaction-conflict retry](0099-provider-policy-transaction-retry.md) | Implemented | Explicit versioned rate, concurrency and unstarted-capacity retries |

| 0100 | [Retry-wake and provisioning transaction-conflict retry](0100-retry-wake-provisioning-transaction-retry.md) | Implemented | Conditional wake and create-only partition/global setup retries |

| 0101 | [Audited repair transaction-conflict retry](0101-audited-repair-transaction-retry.md) | Implemented | Fresh bounded repair recounts and production writer retry coverage audit |
| 0102 | [Shared user-rate controls](0102-shared-user-rate-controls.md) | Implemented | Exact shared-target policy, start compatibility and independent HTTP authorization |
| 0103 | [Bounded dispatch wake hints](0103-bounded-dispatch-wake-hints.md) | Implemented | Database-relative wake advice capped by authoritative polling |
| 0104 | [Recoverable cache projections](0104-recoverable-cache-projections.md) | Implemented | Optional bounded L1/Redis observations, fallback, rebuild and explicit cached wake advice |
| 0105 | [Monotonic clock boundary](0105-monotonic-clock-boundary.md) | Implemented | Local cache expiry clock without replacing PostgreSQL time |
| 0106 | [Runtime telemetry and dashboards](0106-runtime-telemetry-and-dashboards.md) | Implemented | Optional application-owned runtime histograms, exporters and validated dashboard reference |
| 0107 | [Durable audit reporting](0107-durable-audit-reporting.md) | Implemented reference | Atomic capture/backfill, fenced export, application-owned durable sink, runnable command and replay/CI checks |
| 0108 | Removed hosting reference | Retired number | Application-hosting work removed at user request; no deployment assets are required |
| 0109 | [Library delivery scope](0109-library-delivery-scope.md) | Accepted | Keep library implementation/verification; exclude application hosting and deployment completion gates |
| 0110 | [Library completion audit](0110-library-completion-audit.md) | Library verified | Named control scope, single-slot recovery, fixture repairs and final verification evidence |

Completion tracking: [requirement-by-requirement implementation inventory](implementation-status.md)
separates existing library coverage, missing work and application-owned acceptance.

Operator workflows: [operations runbooks](operations/README.md) cover dispatch,
worker recovery, saturation, provider outage, bounded repair, delivery backlog,
backup restore, and graceful termination.

Read the active design and relevant decisions before implementation. The
archive does not override active documents. `README.md` at the repository root
provides the short project overview.

## Recording the next decision

1. Create `docs/0111-short-topic.md` (or the next unused number). Keep one
   substantial decision or coherent design revision per file. Include its
   status, context, decision, consequences, and links to related document IDs.
2. Add the new document to the table above and update the active pointer if it
   replaces a design or roadmap. Mark the older document `Superseded by: 0021`
   and link to the replacement; keep its original filename and number.
3. For a small clarification or typo, edit the existing document in place.
   For a change to a decision, guarantee, or major design, create a new numbered
   document so the earlier reasoning remains visible. Git history retains
   line-by-line revisions.
4. Use synthetic examples. Do not publish customer identities, internal service
   names, credentials, real workload figures, or private deployment details.

Always inspect the directory before assigning the next number.
