# Scheduler migrations

Read the repository-wide [PostgreSQL migration guide](../../../.github/agent-guides/migrations.md)
before adding or changing SQL here.

## Selecting the installation

Set the migration connection's `search_path` to the intended scheduler
schema. The preflight rejects visible scheduler tables or a SQLx ledger
outside `current_schema()`, including temporary tables and fallback
installations. Use the same schema for application connections.

## Audit delivery eligibility

[Migration 20261216173000](20261216173000_index_audit_delivery_eligibility.sql)
adds `scheduler_audit_reporting_deliveries.enqueued_at`. The preflight
checks an existing column before that migration and requires it after
SQLx records the version. [Migration 20261217133839](20261217133839_verify_audit_delivery_enqueue_time.sql)
verifies the result for direct upgrades as well.

The column must be a non-null, full-precision `timestamptz` with the built-in
`statement_timestamp()` default. A missing time can make an unpublished
delivery invisible. If validation fails, keep writers and reporters stopped
and inspect the column and affected rows. Have the schema owner review
any type conversion and restore missing enqueue times before enforcing
the definition. Preserve existing valid times, audit IDs, generation,
lease and publication state. Verify the eligibility index and rerun
preflight and migrations before resuming. Never reset SQLx history.

## Upgrading to one lease per FIFO

Before upgrading an existing database, stop new claims and follow the
[lease drain procedure](../../../docs/operations/recover-workers.md#duplicate-fifo-leases-before-upgrade).
`migrate_postgres` runs a [read-only preflight](../src/fifo_lease_preflight.sql)
under SQLx's migration advisory lock and keeps the lock through migration.
Direct SQL and SQLx CLI users must exclude concurrent migrations and run the
check themselves with error handling enabled. It verifies that an existing
FIFO lease index is valid, unique, on the expected table and keys, and
restricted to leased jobs.
It also checks for a missing index after SQLx recorded the migration and
rejects a missing jobs table when SQLx has recorded successful migrations.
The check compares the stored head and count with the first two active
jobs and the lease itself, counting each distinct job once, including after
`20261216182700_enforce_one_lease_per_fifo.sql`. Complete bounded queue
repair before recovering inconsistent leases. Keep writers stopped through
the upgrade.

## Displaced handoffs

[Migration 20261216202653](20261216202653_record_displaced_handoffs.sql) marks
unstarted leases behind earlier active jobs and handoffs identified by a
head-changing repair audit since claim. Its constraint confines the marker
to unstarted leases. [Migration 20261217130415](20261217130415_verify_and_backfill_displaced_handoffs.sql)
verifies the installed column and constraint and marks any qualifying
handoffs missed when the constraint was already present. The preflight
also rejects incompatible definitions on later runs. Allow time for the
checks and backfill under the jobs table lock. Stop prior writers before
upgrading, since they cannot record or clear displacement.

If the leased FIFO preflight refuses the upgrade, follow the
[drain procedure](../../../docs/operations/recover-workers.md#duplicate-fifo-leases-before-upgrade)
to apply both handoff files in one transaction before running recovery.
SQLx can replay them after the drain without changing recorded handoffs.
