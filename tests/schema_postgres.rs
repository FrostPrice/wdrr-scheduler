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
    assert!(
        sqlx::query("UPDATE scheduler_capacity SET pending_count = 3")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    Ok(())
}
