mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn operational_upgrade_preserves_reservations_and_replays_constraints()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261112000200 {
            sqlx::raw_sql(&migration.sql).execute(&fixture.pool).await?;
        }
    }
    seed_reservations(&fixture.pool).await?;
    assert!(
        sqlx::query("UPDATE scheduler_partitions SET max_in_flight = 1")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    let ddl =
        include_str!("../migrations/20261112000200_record_partition_operational_controls.sql");
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET max_in_flight = 1, provider_concurrency_version = 2",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let stored: (i32, i32, i32, i64) = sqlx::query_as("SELECT max_in_flight, in_flight, unstarted, provider_concurrency_version FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(stored, (1, 2, 1, 2));
    let definitions: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'scheduler_partitions'::regclass AND contype = 'c'").fetch_all(&fixture.pool).await?;
    assert!(
        !definitions
            .iter()
            .any(|d| d == "CHECK ((in_flight <= max_in_flight))")
    );
    assert!(
        definitions
            .iter()
            .any(|d| d.contains("unstarted <= max_unstarted")
                && d.contains("unstarted <= in_flight"))
    );
    assert!(
        definitions
            .iter()
            .any(|d| d.contains("max_unstarted <= max_in_flight"))
    );
    for statement in [
        "UPDATE scheduler_partitions SET in_flight = -1",
        "UPDATE scheduler_partitions SET unstarted = 2",
        "UPDATE scheduler_partitions SET max_unstarted = 2",
        "UPDATE scheduler_partitions SET max_in_flight = 0",
        "UPDATE scheduler_partitions SET provider_concurrency_version = 0",
    ] {
        assert!(
            sqlx::query(statement).execute(&fixture.pool).await.is_err(),
            "{statement}"
        );
    }
    for action in ["partition-drain-changed", "provider-concurrency-changed"] {
        assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason) VALUES ('sample', 'tenant', 'provider', 'operator', $1, 'maintenance')").bind(action).execute(&fixture.pool).await.is_err());
    }
    assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_drain_mode, corrected_drain_mode) VALUES ('sample', 'tenant', 'provider', 'operator', 'partition-drain-changed', 'maintenance', 'paused', 'active')").execute(&fixture.pool).await.is_err());
    assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_max_in_flight, corrected_max_in_flight, previous_concurrency_version, corrected_concurrency_version) VALUES ('sample', 'tenant', 'provider', 'operator', 'provider-concurrency-changed', 'maintenance', 2, 1, 1, 3)").execute(&fixture.pool).await.is_err());
    let constraints: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_constraint WHERE conname IN ('scheduler_partitions_concurrency_version_check', 'scheduler_audit_drain_values_check', 'scheduler_audit_concurrency_values_check')").fetch_one(&fixture.pool).await?;
    assert_eq!(constraints, 3);
    Ok(())
}

async fn seed_reservations(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, in_flight, unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 1, 2, 1)").execute(pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn quoted_fresh_schema_allows_lowering_concurrency_below_reservations()
-> Result<(), Box<dyn std::error::Error>> {
    lower_after_fresh_migration("on").await
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn unquoted_fresh_schema_allows_lowering_concurrency_below_reservations()
-> Result<(), Box<dyn std::error::Error>> {
    lower_after_fresh_migration("off").await
}

async fn lower_after_fresh_migration(quoting: &str) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let options = (*fixture.pool.connect_options())
        .clone()
        .options([("quote_all_identifiers", quoting)]);
    let pool = sqlx::PgPool::connect_with(options).await?;
    wdrr_scheduler_postgres::migrate_postgres(&pool).await?;
    seed_reservations(&pool).await?;
    let counts: (i32, i32, i32, i32) = sqlx::query_as(
        "UPDATE scheduler_partitions SET max_in_flight=1
         RETURNING max_in_flight,in_flight,max_unstarted,unstarted",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(counts, (1, 2, 1, 1));
    assert!(
        sqlx::query("UPDATE scheduler_partitions SET max_unstarted=2")
            .execute(&pool)
            .await
            .is_err()
    );
    Ok(())
}
