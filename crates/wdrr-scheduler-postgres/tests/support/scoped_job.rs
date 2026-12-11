use super::postgres::PostgresFixture;
use wdrr_scheduler_postgres::migrate_postgres;

pub async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (pending_count, max_pending) VALUES (1, 10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, pending_count, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 2, 2, 2, 16, 10, 10, 1, 1, 2, 2)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight, next_sequence, head_sequence, pending_count, deficit, visit_funded) VALUES ('sample', 'tenant', 'provider', 'user', 1, 2, 1, 1, 1, true)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, ready_at, expires_at, previous_attempts, transition_version) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, 'retry_wait', clock_timestamp() + interval '1 hour', clock_timestamp() + interval '2 hours', 1, 1)").execute(&fixture.pool).await?;
    Ok(())
}
