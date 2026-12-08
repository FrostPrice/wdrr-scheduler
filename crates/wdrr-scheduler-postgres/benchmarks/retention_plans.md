# Bounded retention candidate plans

Synthetic PostgreSQL 17 fixture capture for decision
[0084](../../../docs/decisions/lifecycle.md#decision-0084). Reproduce with:

```sh
cargo test -p wdrr-scheduler-postgres --test retention_postgres deep_candidate_pages_use_timestamp_id_index_bounds_with_generic_plans -- --ignored --nocapture
```

The fixture contains 20,000 terminal jobs and 20,000 published events with tied
age anchors. It analyzes both tables, forces PostgreSQL's generic prepared-query
planner, and runs the actual embedded candidate SQL after `job-19990`, requesting
three rows. This exercises a deep keyset page without enabling planner hints or
disabling sequential scans. No content is scrubbed in this plan-only fixture.

| Candidate class | Plan | Actual rows | Shared buffer hits | Heap fetches |
| --- | --- | --- | --- | --- |
| Terminal payload | Limit → Index Only Scan on scheduler_jobs_retention | 3 | 4 | 3 |
| Published body | Limit → Index Only Scan on scheduler_outbox_retention | 3 | 3 | 3 |

Both scans put the age upper bound and timestamp/ID lower bound in `Index Cond`.
Neither reports rows removed by a post-index filter. The lower keyset bound uses
COALESCE on cursor parameters (negative infinity for a new sweep), avoiding an
optional OR condition that can leave deep continuation as a scan filter under a
generic plan. Candidate limiting precedes any publication/parent/lock checks;
separate tests verify continuation past locked and unpublished prefixes.

This confirms the candidate query shape on one synthetic fixture. It does not
establish production timings, total transaction bounds, storage reclamation,
concurrent hot-path impact, vacuum capacity or a representative load profile.
