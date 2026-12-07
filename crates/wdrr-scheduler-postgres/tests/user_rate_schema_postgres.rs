mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;
use wdrr_scheduler_postgres::migrate_postgres;

const ANCHOR: &str =
    include_str!("../migrations/20261207140000_record_shared_user_start_anchor.sql");

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn user_start_anchor_bootstraps_once_and_tracks_only_start_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    sqlx::raw_sql(include_str!(
        "../migrations/202609250001_create_scheduler_schema.sql"
    ))
    .execute(&f.pool)
    .await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us, next_allowed_at) VALUES ('provider', 'sample', 'tenant', 'provider', 'user', 1000000, '2020-01-01 00:00:01+00'), ('tenant', 'sample', 'tenant', '', 'user', 1000000, '2020-01-01 00:00:01+00'), ('namespace', 'sample', '', '', 'user', 1000000, NULL)").execute(&f.pool).await?;
    sqlx::raw_sql(ANCHOR).execute(&f.pool).await?;
    let bootstrapped: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_user_rates WHERE last_start_at = '2020-01-01 00:00:00+00'",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(bootstrapped, 2);
    // Policy changes never synthesize a start, including on never-started rows.
    sqlx::query("UPDATE scheduler_user_rates SET policy_version = 2, start_interval_us = 2000000, next_allowed_at = '2020-01-01 00:00:10+00'").execute(&f.pool).await?;
    let anchors: (i64, i64) = sqlx::query_as("SELECT count(*) FILTER (WHERE last_start_at = '2020-01-01 00:00:00+00'), count(*) FILTER (WHERE last_start_at IS NULL) FROM scheduler_user_rates").fetch_one(&f.pool).await?;
    assert_eq!(anchors, (2, 1));
    sqlx::raw_sql(ANCHOR).execute(&f.pool).await?;
    assert_eq!(sqlx::query_as::<_, (i64, i64)>("SELECT count(*) FILTER (WHERE last_start_at = '2020-01-01 00:00:00+00'), count(*) FILTER (WHERE last_start_at IS NULL) FROM scheduler_user_rates").fetch_one(&f.pool).await?, anchors);
    // An old start writer supplies no anchor. A new writer supplies it explicitly.
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = '2020-01-01 00:00:12+00' WHERE scope = 'tenant'").execute(&f.pool).await?;
    assert!(sqlx::query_scalar::<_, bool>("SELECT last_start_at = '2020-01-01 00:00:10+00' FROM scheduler_user_rates WHERE scope = 'tenant'").fetch_one(&f.pool).await?);
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = '2020-01-01 00:00:15+00', last_start_at = '2020-01-01 00:00:11+00' WHERE scope = 'provider'").execute(&f.pool).await?;
    assert!(sqlx::query_scalar::<_, bool>("SELECT last_start_at = '2020-01-01 00:00:11+00' FROM scheduler_user_rates WHERE scope = 'provider'").fetch_one(&f.pool).await?);
    let before: Vec<String> =
        sqlx::query_scalar("SELECT to_jsonb(r)::text FROM scheduler_user_rates r ORDER BY scope")
            .fetch_all(&f.pool)
            .await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = '2020-01-01 00:00:20+00'")
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    assert!(sqlx::query("UPDATE scheduler_user_rates SET last_start_at = next_allowed_at + interval '1 second' WHERE scope = 'provider'").execute(&f.pool).await.is_err());
    assert!(
        sqlx::query(
            "UPDATE scheduler_user_rates SET next_allowed_at = NULL WHERE scope = 'tenant'"
        )
        .execute(&f.pool)
        .await
        .is_err()
    );
    // Replayed DDL and normal repeated SQLx migration preserve policy and anchors.
    migrate_postgres(&f.pool).await?;
    migrate_postgres(&f.pool).await?;
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT to_jsonb(r)::text FROM scheduler_user_rates r ORDER BY scope"
        )
        .fetch_all(&f.pool)
        .await?,
        before
    );
    let definition: String = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'scheduler_user_rates'::regclass AND conname = 'scheduler_user_rates_start_anchor_check'").fetch_one(&f.pool).await?;
    assert!(definition.contains("last_start_at <= next_allowed_at"));
    let trigger: String = sqlx::query_scalar("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid = 'scheduler_user_rates'::regclass AND tgname = 'scheduler_user_rates_legacy_start'").fetch_one(&f.pool).await?;
    assert!(trigger.contains("BEFORE UPDATE OF next_allowed_at"));
    assert!(trigger.contains("scheduler_track_legacy_user_start()"));
    Ok(())
}
