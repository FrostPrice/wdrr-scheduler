# Scheduler migrations

Read the repository-wide [PostgreSQL migration guide](../../../.github/agent-guides/migrations.md)
before adding or changing SQL here.

## Upgrading to one lease per FIFO

Before applying `20261216182700_enforce_one_lease_per_fifo.sql` to an existing
database, stop new claims and follow the
[lease drain procedure](../../../docs/operations/recover-workers.md#duplicate-fifo-leases-before-upgrade).
`migrate_postgres` runs a [read-only preflight](../src/fifo_lease_preflight.sql)
before SQLx. Direct SQL and SQLx CLI users must run that check themselves with
error handling enabled. Keep writers stopped between preflight and index creation.
