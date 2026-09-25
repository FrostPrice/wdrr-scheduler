mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn migration_creates_bounded_durable_state() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;

    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() \
         AND table_name IN ('scheduler_capacity', 'scheduler_partitions', \
         'scheduler_user_queues', 'scheduler_user_rates', 'scheduler_jobs', \
         'scheduler_outbox', 'scheduler_audit')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(tables, 7);

    assert!(
        sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (0)")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (2)")
        .execute(&fixture.pool)
        .await?;

    sqlx::raw_sql(include_str!(
        "../migrations/202609250001_create_scheduler_schema.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;

    let capacity: (i64, i64) = sqlx::query_as(
        "SELECT pending_count, max_pending FROM scheduler_capacity WHERE singleton = true",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(capacity, (0, 2));

    let indexes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() \
         AND indexname IN ('scheduler_active_ring', 'scheduler_jobs_active_fifo', \
         'scheduler_jobs_expiry', 'scheduler_jobs_lease_expiry', \
         'scheduler_outbox_backlog', 'scheduler_audit_partition')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(indexes, 6);

    assert!(
        sqlx::query("UPDATE scheduler_capacity SET pending_count = 3")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    Ok(())
}
