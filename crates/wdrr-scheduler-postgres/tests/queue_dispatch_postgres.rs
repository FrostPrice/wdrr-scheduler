mod support {
    pub mod inspection_queue;
    pub mod postgres;
}
use support::{inspection_queue::seed, postgres::PostgresFixture};
use wdrr_scheduler_core::{
    EffectiveUserId, NamespaceId, PartitionKey, ProviderId, QueueDispatchBlock as Block,
    QueueDispatchInspectionRepository, StoredJobState, TenantId, UserRateScope,
};
use wdrr_scheduler_postgres::PostgresInspectionRepository;

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn user() -> EffectiveUserId {
    EffectiveUserId::new("user").unwrap()
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn dispatch_snapshot_explains_multiple_gates_without_awarding_credit()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let initial = repository.queue_dispatch(&key(), &user()).await?.unwrap();
    assert!(initial.blockers.is_empty());
    assert_eq!(
        (
            initial.queue.deficit,
            initial.queue.visit_funded,
            initial.quantum
        ),
        (0, false, 1)
    );
    assert!(initial.stored_user_start_interval.is_none());
    let rate_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_user_rates")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(rate_rows, 0);
    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused', in_flight = 2, unstarted = 2, provider_next_slot_at = clock_timestamp() + interval '1 hour'").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET held = true")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() + interval '1 hour', expires_at = clock_timestamp() - interval '1 hour', cancellation_requested = true").execute(&fixture.pool).await?;
    let blocked = repository.queue_dispatch(&key(), &user()).await?.unwrap();
    assert_eq!(
        blocked.blockers,
        [
            Block::PartitionInactive,
            Block::QueueHeld,
            Block::NotYetAvailable,
            Block::BusinessDeadline,
            Block::CancellationRequested,
            Block::ProviderConcurrency,
            Block::UnstartedCapacity,
            Block::ProviderRate
        ]
    );
    let credit: (i64, bool) =
        sqlx::query_as("SELECT deficit, visit_funded FROM scheduler_user_queues")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(credit, (0, false));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retry_readiness_and_expired_leases_are_observed_without_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_jobs SET state = 'retry_wait', ready_at = clock_timestamp() + interval '1 hour'").execute(&fixture.pool).await?;
    assert_eq!(
        repository
            .queue_dispatch(&key(), &user())
            .await?
            .unwrap()
            .blockers,
        [Block::NotYetAvailable]
    );
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() - interval '1 second'")
        .execute(&fixture.pool)
        .await?;
    let due = repository.queue_dispatch(&key(), &user()).await?.unwrap();
    assert!(due.blockers.is_empty());
    assert_eq!(due.queue.head.unwrap().state, StoredJobState::RetryWait);
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', lease_token = 'token', claimed_at = clock_timestamp() - interval '3 minutes', lease_expires_at = clock_timestamp() - interval '1 minute', handoff_expires_at = clock_timestamp() - interval '2 minutes'").execute(&fixture.pool).await?;
    assert_eq!(
        repository
            .queue_dispatch(&key(), &user())
            .await?
            .unwrap()
            .blockers,
        [Block::HeadLeased]
    );
    let state: String = sqlx::query_scalar("SELECT state FROM scheduler_jobs")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(state, "leased");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shared_rate_scopes_and_policy_mismatch_use_the_resolved_rate_key()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    for (scope, tenant, provider, expected) in [
        (
            "provider",
            "tenant",
            "provider",
            UserRateScope::ProviderOnly,
        ),
        ("tenant", "tenant", "", UserRateScope::TenantGlobal),
        ("namespace", "", "", UserRateScope::NamespaceGlobal),
    ] {
        sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = clock_timestamp() - interval '1 second'").execute(&fixture.pool).await?;
        sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us, next_allowed_at) VALUES ($1, 'sample', $2, $3, 'user', 1, clock_timestamp() + interval '1 hour')").bind(scope).bind(tenant).bind(provider).execute(&fixture.pool).await?;
        sqlx::query("UPDATE scheduler_partitions SET user_rate_scope = $1")
            .bind(scope)
            .execute(&fixture.pool)
            .await?;
        let snapshot = repository.queue_dispatch(&key(), &user()).await?.unwrap();
        assert_eq!(snapshot.user_rate_scope, expected);
        assert_eq!(snapshot.blockers, [Block::UserRate]);
        assert!(snapshot.user_next_allowed_at.unwrap() > snapshot.observed_at);
    }
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = NULL, start_interval_us = 2 WHERE scope = 'namespace'").execute(&fixture.pool).await?;
    let snapshot = repository.queue_dispatch(&key(), &user()).await?.unwrap();
    assert_eq!(snapshot.blockers, [Block::UserRatePolicyMismatch]);
    assert_ne!(
        snapshot.stored_user_start_interval,
        Some(snapshot.user_start_interval)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn dispatch_snapshot_supports_empty_missing_and_read_only_scopes()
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
    let repository = PostgresInspectionRepository::new(pool.clone());
    assert!(
        repository
            .queue_dispatch(&key(), &EffectiveUserId::new("missing")?)
            .await?
            .is_none()
    );
    assert!(repository.queue_dispatch(&key(), &user()).await?.is_some());
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 0, head_sequence = NULL")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository
            .queue_dispatch(&key(), &user())
            .await?
            .unwrap()
            .blockers,
        [Block::Empty]
    );
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn later_lease_blocks_dispatch_eligibility_and_timed_wakes_even_after_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        EligibilityLimit, HandoffRecoveryRepository, PartitionEligibilityInspectionRepository,
        PartitionWakeInspectionRepository,
    };
    use wdrr_scheduler_postgres::PostgresHandoffRecoveryRepository;
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_capacity SET pending_count=2;
         UPDATE scheduler_partitions SET pending_count=2,in_flight=1,unstarted=1;
         UPDATE scheduler_user_queues SET next_sequence=3,pending_count=2;
         INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,
         application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at,state,
         lease_owner,lease_token,claimed_at,handoff_expires_at,lease_expires_at)
         VALUES ('later','sample','tenant','provider','user',2,'later',1,'inline',1,''::bytea,
         clock_timestamp()+interval '1 hour','leased','worker','later-token',clock_timestamp()-interval '3 minutes',
         clock_timestamp()-interval '2 minutes',clock_timestamp()-interval '1 minute');",
    ).execute(&f.pool).await?;
    let repo = PostgresInspectionRepository::new(f.pool.clone());
    let limit = EligibilityLimit::new(1)?;
    let snapshot = repo.queue_dispatch(&key(), &user()).await?.unwrap();
    assert_eq!(snapshot.queue.head.unwrap().state, StoredJobState::Pending);
    assert_eq!(snapshot.blockers, [Block::HeadLeased]);
    let eligibility = repo.partition_eligibility(&key(), limit).await?.unwrap();
    assert_eq!(eligibility.eligible_count, 0);
    assert_eq!(eligibility.blockers[0].blocker, Block::HeadLeased);
    let hint = repo.partition_wake_hint(&key(), limit).await?.unwrap();
    assert!(hint.complete);
    assert!(hint.next_timed_opportunity_at.is_none());
    PostgresHandoffRecoveryRepository::new(f.pool)
        .recover_expired(std::num::NonZeroU16::MIN)
        .await?;
    let hint = repo.partition_wake_hint(&key(), limit).await?.unwrap();
    assert_eq!(hint.next_timed_opportunity_at, Some(hint.observed_at));
    Ok(())
}
