# 0094 — Main implementation before load validation

Status: Accepted user-directed delivery sequence.

## Context

The user explicitly directed that load testing can happen later while the main
implementation goal continues. The roadmap and requirement inventory distinguish
library work from representative workload/SLO and production cutover acceptance,
but the branch checklist previously grouped load execution into the current
completion package.

## Decision

Finish the required main library implementation and functional verification first.
Defer load-test execution, representative/stress workload runs, workload-derived
performance acceptance and load-related storage/vacuum/overhead validation to a
later phase. Do not run the dedicated dispatch/retention load benchmarks as a
prerequisite for the current main implementation delivery.

Keep required contracts, durable correctness, authorization, failure/replay,
concurrency, shutdown, regression, generated-artifact and live API checks in scope.
Finite synthetic correctness/race/failure fixtures remain functional verification;
they do not establish representative load or production performance acceptance.
The current outcome retry and response-loss checks retain that functional scope.

Do not remove/disable load fixtures, rewrite historical captures or declare load
criteria passed. Record exact functional test selections and exclusions; a
functional-only run must not be described as the full ignored/load suite. Existing
CI configuration is unchanged by this sequencing decision. Later load acceptance
must inspect actual workload inputs and measured results before production
cutover. No throughput/SLO figures or deployment defaults are invented here.

This defers load validation, not the remaining main implementation features in
[0087](0087-main-implementation-completion.md) and the
[requirement inventory](implementation-status.md). Other explicitly required
application/deployment acceptance remains tracked with its current ownership;
the load deferral does not imply production enablement or a completed release.

## Consequences

Current-phase completion is judged against implemented main functionality and
its required functional checks. Dedicated load runs and their acceptance evidence
remain open for the later validation phase, rather than blocking this delivery.
The core scheduler contract and runtime/schema behavior are unchanged.
