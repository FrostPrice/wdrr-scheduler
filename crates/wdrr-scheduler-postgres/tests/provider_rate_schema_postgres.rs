mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provider_rate_upgrade_bootstraps_once_and_preserves_later_null_anchors()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261112000000 {
            sqlx::raw_sql(&migration.sql).execute(&fixture.pool).await?;
        }
    }
    for provider in ["started", "empty"] {
        sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', $1, 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1000000, 2, 2)").bind(provider).execute(&fixture.pool).await?;
    }
    sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at = '2020-01-01 00:00:01+00' WHERE provider = 'started'").execute(&fixture.pool).await?;
    let ddl = include_str!("../migrations/20261112000000_record_provider_rate_policy.sql");
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    let bootstrapped: (i64, bool) = sqlx::query_as("SELECT provider_rate_version, provider_last_start_at = '2020-01-01 00:00:00+00'::timestamptz FROM scheduler_partitions WHERE provider = 'started'").fetch_one(&fixture.pool).await?;
    assert_eq!(bootstrapped, (1, true));
    sqlx::query("UPDATE scheduler_partitions SET provider_start_interval_us = 2000000, provider_next_slot_at = '2020-01-01 00:00:02+00', provider_rate_version = 2 WHERE provider = 'empty'").execute(&fixture.pool).await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let preserved: (i64, bool) = sqlx::query_as("SELECT provider_rate_version, provider_last_start_at IS NULL FROM scheduler_partitions WHERE provider = 'empty'").fetch_one(&fixture.pool).await?;
    assert_eq!(preserved, (2, true));
    let constraints: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_constraint WHERE conname IN ('scheduler_partitions_provider_rate_metadata_check', 'scheduler_audit_provider_rate_values_check')").fetch_one(&fixture.pool).await?;
    assert_eq!(constraints, 2);
    assert!(
        sqlx::query("UPDATE scheduler_partitions SET provider_rate_version = 0")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason) VALUES ('sample', 'tenant', 'started', 'operator', 'provider-rate-changed', 'tuning')").execute(&fixture.pool).await.is_err());
    Ok(())
}
