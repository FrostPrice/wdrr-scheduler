mod support {
    pub mod postgres;
}
use std::time::Duration;
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, ErrorCode, NamespaceId, PartitionKey, ProviderId, ProviderRateCommand,
    ProviderRateError, ProviderRateInspectionRepository, ProviderRateLimit, ProviderRateOutcome,
    ProviderRateRepository, TenantId,
};
use wdrr_scheduler_postgres::{PostgresProviderRateRepository, migrate_postgres};
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn command(interval: Duration) -> ProviderRateCommand {
    ProviderRateCommand {
        partition: key(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("rate-tuning").unwrap(),
        rate: ProviderRateLimit::new(interval).unwrap(),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1000000, 2, 2)").execute(&fixture.pool).await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn rate_updates_retain_the_original_start_anchor_across_repeated_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_start_interval_us = 3600000000, provider_last_start_at = statement_timestamp() - interval '1 minute', provider_next_slot_at = statement_timestamp() + interval '59 minutes'").execute(&fixture.pool).await?;
    let repository = PostgresProviderRateRepository::new(fixture.pool.clone());
    let original = repository.provider_rate(&key()).await?.unwrap();
    let anchor = original.last_authorized_start_at.unwrap();
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_micros(300_000_000_000_000_000)))
            .await,
        Err(ProviderRateError::InvalidInterval)
    );
    assert_eq!(repository.provider_rate(&key()).await?.unwrap(), original);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    for (index, (interval, bound)) in [(10800, 10800), (7200, 10800), (14400, 14400), (1800, 14400)]
        .into_iter()
        .enumerate()
    {
        let updated = match repository
            .set_provider_rate(&command(Duration::from_secs(interval)))
            .await?
        {
            ProviderRateOutcome::Changed(snapshot) => snapshot,
            other => panic!("unexpected update: {other:?}"),
        };
        assert_eq!(updated.version, index as u64 + 2);
        assert_eq!(updated.last_authorized_start_at, Some(anchor));
        assert_eq!(
            updated.next_slot_at.unwrap().duration_since(anchor)?,
            Duration::from_secs(bound)
        );
    }
    let stored = repository.provider_rate(&key()).await?.unwrap();
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_secs(1800)))
            .await?,
        ProviderRateOutcome::AlreadyInRequestedState(stored)
    );
    let audit: Vec<(i64, i64, String, String, bool)> = sqlx::query_as("SELECT previous_provider_rate_version, corrected_provider_rate_version, actor, reason, corrected_provider_next_slot_at >= previous_provider_next_slot_at FROM scheduler_audit ORDER BY audit_id").fetch_all(&fixture.pool).await?;
    assert_eq!(audit.len(), 4);
    assert!(audit.iter().enumerate().all(|(index, row)| row
        == &(
            (index + 1) as i64,
            (index + 2) as i64,
            "operator".into(),
            "rate-tuning".into(),
            true
        )));
    let limits: (i32, i32, i32, i32, i64, String, i64) = sqlx::query_as("SELECT max_in_flight, max_unstarted, in_flight, unstarted, user_start_interval_us, mode, coordinator_fence FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(limits, (2, 2, 0, 0, 1, "active".into(), 0));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn concurrent_setters_audit_once_without_inventing_a_start()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresProviderRateRepository::new(fixture.pool.clone());
    let cmd = command(Duration::from_secs(2));
    let (a, b) = tokio::join!(
        repository.set_provider_rate(&cmd),
        repository.set_provider_rate(&cmd)
    );
    let (changed, repeated) = match (a?, b?) {
        (ProviderRateOutcome::Changed(a), ProviderRateOutcome::AlreadyInRequestedState(b))
        | (ProviderRateOutcome::AlreadyInRequestedState(b), ProviderRateOutcome::Changed(a)) => {
            (a, b)
        }
        other => panic!("unexpected concurrent outcomes: {other:?}"),
    };
    assert_eq!(changed, repeated);
    assert_eq!(changed.version, 2);
    assert!(changed.last_authorized_start_at.is_none());
    let due: bool = sqlx::query_scalar(
        "SELECT provider_next_slot_at <= clock_timestamp() FROM scheduler_partitions",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(due);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(count, 1);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn refusals_and_audit_failure_preserve_the_policy() -> Result<(), Box<dyn std::error::Error>>
{
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresProviderRateRepository::new(fixture.pool.clone());
    let mut missing = command(Duration::from_secs(2));
    missing.partition.provider = ProviderId::new("missing")?;
    assert_eq!(
        repository.set_provider_rate(&missing).await?,
        ProviderRateOutcome::NotFound
    );
    assert!(
        repository
            .provider_rate(&missing.partition)
            .await?
            .is_none()
    );
    sqlx::query("UPDATE scheduler_partitions SET provider_rate_version = 9223372036854775807")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_secs(2)))
            .await,
        Err(ProviderRateError::VersionExhausted)
    );
    assert!(matches!(
        repository
            .set_provider_rate(&command(Duration::from_secs(1)))
            .await?,
        ProviderRateOutcome::AlreadyInRequestedState(_)
    ));
    sqlx::query("UPDATE scheduler_partitions SET provider_rate_version = 1")
        .execute(&fixture.pool)
        .await?;
    let original = repository.provider_rate(&key()).await?.unwrap();
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_micros(i64::MAX as u64)))
            .await,
        Err(ProviderRateError::InvalidInterval)
    );
    fixture.reject_audit_inserts().await?;
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_secs(2)))
            .await,
        Err(ProviderRateError::Unavailable)
    );
    assert_eq!(repository.provider_rate(&key()).await?.unwrap(), original);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn policy_inspection_works_in_read_only_transactions()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let repository = PostgresProviderRateRepository::new(pool.clone());
    let snapshot = repository.provider_rate(&key()).await?.unwrap();
    assert_eq!(snapshot.version, 1);
    assert_eq!(snapshot.rate.start_interval(), Duration::from_secs(1));
    assert_eq!(
        repository
            .set_provider_rate(&command(Duration::from_secs(2)))
            .await,
        Err(ProviderRateError::Unavailable)
    );
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn legacy_start_after_a_policy_update_refreshes_the_next_update_anchor()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresProviderRateRepository::new(fixture.pool.clone());
    repository
        .set_provider_rate(&command(Duration::from_secs(2)))
        .await?;
    sqlx::query("UPDATE scheduler_partitions SET in_flight = 1, unstarted = 1")
        .execute(&fixture.pool)
        .await?;
    // The old statement knows neither the policy version nor the new anchor.
    sqlx::query("UPDATE scheduler_partitions SET unstarted = unstarted - 1, provider_next_slot_at = statement_timestamp() + interval '2 seconds'").execute(&fixture.pool).await?;
    let legacy = repository.provider_rate(&key()).await?.unwrap();
    assert_eq!(legacy.version, 2);
    let anchor = legacy.last_authorized_start_at.unwrap();
    assert_eq!(
        legacy.next_slot_at.unwrap().duration_since(anchor)?,
        Duration::from_secs(2)
    );
    let updated = match repository
        .set_provider_rate(&command(Duration::from_secs(3600)))
        .await?
    {
        ProviderRateOutcome::Changed(snapshot) => snapshot,
        other => panic!("expected update: {other:?}"),
    };
    assert_eq!(
        updated.next_slot_at.unwrap().duration_since(anchor)?,
        Duration::from_secs(3600)
    );
    assert_eq!(updated.last_authorized_start_at, Some(anchor));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn rate_change_after_downtime_uses_database_now_without_start_credit()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_last_start_at = '2020-01-01 00:00:00+00', provider_next_slot_at = '2020-01-01 00:00:01+00'").execute(&fixture.pool).await?;
    let before: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&fixture.pool)
        .await?;
    let repository = PostgresProviderRateRepository::new(fixture.pool.clone());
    let updated = match repository
        .set_provider_rate(&command(Duration::from_secs(2)))
        .await?
    {
        ProviderRateOutcome::Changed(snapshot) => snapshot,
        other => panic!("expected update: {other:?}"),
    };
    let after: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&fixture.pool)
        .await?;
    assert!(updated.next_slot_at.unwrap() >= before.into());
    assert!(updated.next_slot_at.unwrap() <= after.into());
    let unchanged_anchor: bool = sqlx::query_scalar("SELECT provider_last_start_at = '2020-01-01 00:00:00+00'::timestamptz FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert!(unchanged_anchor);
    Ok(())
}
