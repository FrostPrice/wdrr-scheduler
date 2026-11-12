mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unstarted_policy_upgrade_preserves_handoffs_and_replays()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261112000300 {
            sqlx::raw_sql(&migration.sql).execute(&fixture.pool).await?;
        }
    }
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, in_flight, unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 2, 2)").execute(&fixture.pool).await?;
    let ddl = include_str!("../migrations/20261112000300_record_unstarted_capacity_policy.sql");
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    let initial: (i32, i32, i32, i64) = sqlx::query_as("SELECT max_unstarted, unstarted, in_flight, unstarted_capacity_version FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(initial, (2, 2, 2, 1));
    sqlx::query("UPDATE scheduler_partitions SET unstarted_capacity_version = 2")
        .execute(&fixture.pool)
        .await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let version: i64 =
        sqlx::query_scalar("SELECT unstarted_capacity_version FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(version, 2);
    let constraints: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname IN ('scheduler_partitions_unstarted_capacity_version_check', 'scheduler_audit_unstarted_capacity_values_check')").fetch_all(&fixture.pool).await?;
    assert_eq!(constraints.len(), 2);
    assert!(
        constraints
            .iter()
            .any(|c| c.contains("unstarted_capacity_version > 0"))
    );
    assert!(
        constraints.iter().any(|c| c.contains(
            "corrected_unstarted_capacity_version - previous_unstarted_capacity_version"
        ) && c.contains("= 1"))
    );
    for sql in [
        "UPDATE scheduler_partitions SET max_unstarted = 1",
        "UPDATE scheduler_partitions SET max_unstarted = 3",
        "UPDATE scheduler_partitions SET unstarted_capacity_version = 0",
        "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason) VALUES ('sample', 'tenant', 'provider', 'operator', 'unstarted-capacity-changed', 'tuning')",
        "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_unstarted_capacity, corrected_unstarted_capacity, previous_unstarted_capacity_version, corrected_unstarted_capacity_version) VALUES ('sample', 'tenant', 'provider', 'operator', 'unstarted-capacity-changed', 'tuning', 2, 1, 1, 3)",
    ] {
        assert!(
            sqlx::query(sql).execute(&fixture.pool).await.is_err(),
            "{sql}"
        );
    }
    Ok(())
}
