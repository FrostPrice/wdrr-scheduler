mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn inspection_index_upgrade_includes_held_queues_and_replays()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261112000400 {
            sqlx::raw_sql(&migration.sql).execute(&fixture.pool).await?;
        }
    }
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight, pending_count, next_sequence, head_sequence, held) VALUES ('sample', 'tenant', 'provider', 'held', 1, 1, 2, 1, true), ('sample', 'tenant', 'provider', 'empty', 1, 0, 1, NULL, false)").execute(&fixture.pool).await?;
    let before: Vec<(String, i64, bool)> = sqlx::query_as("SELECT effective_user, ring_position, held FROM scheduler_user_queues ORDER BY ring_position").fetch_all(&fixture.pool).await?;
    let ddl = include_str!("../migrations/20261112000400_index_active_queue_inspection.sql");
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::raw_sql(ddl).execute(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261216173100_index_inspection_filters.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    let alias: String =
        sqlx::query_scalar("SELECT pg_get_indexdef('scheduler_inspect_active_alias'::regclass)")
            .fetch_one(&fixture.pool)
            .await?;
    assert!(alias.contains("(namespace, tenant, provider, display_alias, ring_position)"));
    assert!(alias.contains("pending_count > 0") && alias.contains("display_alias IS NOT NULL"));
    for (index, columns) in [
        (
            "scheduler_inspect_provider",
            "(provider, namespace, tenant)",
        ),
        (
            "scheduler_inspect_provider_alias",
            "(display_alias, namespace, tenant, provider)",
        ),
    ] {
        let ddl: String = sqlx::query_scalar("SELECT pg_get_indexdef($1::text::regclass)")
            .bind(index)
            .fetch_one(&fixture.pool)
            .await?;
        assert!(ddl.contains(columns));
    }
    let after: Vec<(String, i64, bool)> = sqlx::query_as("SELECT effective_user, ring_position, held FROM scheduler_user_queues ORDER BY ring_position").fetch_all(&fixture.pool).await?;
    assert_eq!(before, after);
    let definition: (String, String, bool, bool) = sqlx::query_as("SELECT pg_get_indexdef(indexrelid), pg_get_expr(indpred, indrelid), indisvalid, indisready FROM pg_index WHERE indexrelid = 'scheduler_inspect_active_queues'::regclass").fetch_one(&fixture.pool).await?;
    assert!(
        definition
            .0
            .contains("(namespace, tenant, provider, ring_position)")
    );
    assert_eq!(definition.1, "(pending_count > 0)");
    assert!(definition.2 && definition.3);
    let scheduling_predicate: String = sqlx::query_scalar("SELECT pg_get_expr(indpred, indrelid) FROM pg_index WHERE indexrelid = 'scheduler_active_ring'::regclass").fetch_one(&fixture.pool).await?;
    assert!(scheduling_predicate.contains("NOT held"));
    Ok(())
}
