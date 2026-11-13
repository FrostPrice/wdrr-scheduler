mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retry_wake_audit_upgrade_preserves_jobs_and_replays()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261113000000 {
            sqlx::raw_sql(&migration.sql).execute(&fixture.pool).await?;
        }
    }
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight, next_sequence, head_sequence, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 1, 2, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, ready_at, expires_at, previous_attempts, transition_version) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, 'retry_wait', clock_timestamp() + interval '1 hour', clock_timestamp() + interval '2 hours', 1, 1)").execute(&fixture.pool).await?;
    let before: (String, i64, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as("SELECT state, transition_version, ready_at FROM scheduler_jobs")
            .fetch_one(&fixture.pool)
            .await?;
    let ddl = include_str!("../migrations/20261113000000_record_retry_wake_audit.sql");
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let after: (String, i64, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as("SELECT state, transition_version, ready_at FROM scheduler_jobs")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(before, after);
    let definition: String = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass AND conname = 'scheduler_audit_retry_wake_values_check'").fetch_one(&fixture.pool).await?;
    assert!(definition.contains("previous_retry_ready_at > corrected_retry_ready_at"));
    assert!(definition.contains("retry_wake_transition_version > 0"));
    for sql in [
        "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason) VALUES ('sample', 'tenant', 'provider', 'operator', 'retry-woken', 'recovered')",
        "INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, job_id, actor, action, reason, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version) VALUES ('sample', 'tenant', 'provider', 'user', 'job', 'operator', 'retry-woken', 'recovered', statement_timestamp(), statement_timestamp(), 1)",
        "INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, job_id, actor, action, reason, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version) VALUES ('sample', 'tenant', 'provider', 'user', 'job', 'operator', 'retry-woken', 'recovered', 'infinity', statement_timestamp(), 1)",
        "INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, job_id, actor, action, reason, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version) VALUES ('sample', 'tenant', 'provider', 'user', 'job', 'operator', 'retry-woken', 'recovered', statement_timestamp() + interval '1 hour', statement_timestamp(), 0)",
    ] {
        assert!(
            sqlx::query(sql).execute(&fixture.pool).await.is_err(),
            "{sql}"
        );
    }
    sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, job_id, actor, action, reason, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version) VALUES ('sample', 'tenant', 'provider', 'user', 'job', 'operator', 'retry-woken', 'recovered', statement_timestamp() + interval '1 hour', statement_timestamp(), 1)").execute(&fixture.pool).await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    let audits: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action = 'retry-woken'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(audits, 1);
    Ok(())
}
