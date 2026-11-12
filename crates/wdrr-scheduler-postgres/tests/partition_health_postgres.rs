mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn key(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1000, 1, 1, 1, 1, 16, 10, 10, 1000, 2, 1)").execute(&fixture.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn health_combines_mode_capacity_rate_and_coordinator_observations()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    assert_eq!(repo.partition_health(&key("missing")).await?, None);
    let empty = repo.partition_health(&key("provider")).await?.unwrap();
    assert_eq!(empty.coordinator_status, CoordinatorStatus::Unowned);
    assert_eq!(empty.coordinator_owner, None);
    assert_eq!(
        empty.dispatch_blockers,
        [PartitionDispatchBlock::NoPendingWork]
    );
    assert_eq!(
        (
            empty.provider_rate_version,
            empty.provider_concurrency_version,
            empty.unstarted_capacity_version
        ),
        (1, 1, 1)
    );
    assert_eq!(
        empty.provider_start_interval,
        std::time::Duration::from_millis(1)
    );
    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused', pending_count = 2, in_flight = 2, unstarted = 1, coordinator_owner = 'coordinator', coordinator_fence = 7, coordinator_expires_at = clock_timestamp() + interval '1 hour', provider_next_slot_at = clock_timestamp() + interval '1 hour'").execute(&fixture.pool).await?;
    let blocked = repo.partition_health(&key("provider")).await?.unwrap();
    assert_eq!(blocked.coordinator_status, CoordinatorStatus::Live);
    assert_eq!(
        blocked.coordinator_owner,
        Some(CoordinatorId::new("coordinator")?)
    );
    assert_eq!(
        blocked.partition.coordinator_fence,
        Some(SchedulerFence::new(7)?)
    );
    assert_eq!(
        blocked.dispatch_blockers,
        [
            PartitionDispatchBlock::Paused,
            PartitionDispatchBlock::ProviderConcurrency,
            PartitionDispatchBlock::UnstartedCapacity,
            PartitionDispatchBlock::ProviderRate
        ]
    );
    assert!(blocked.provider_next_slot_at.unwrap() > blocked.observed_at);
    assert!(blocked.partition.coordinator_expires_at.unwrap() > blocked.observed_at);
    sqlx::query("UPDATE scheduler_partitions SET mode = 'draining', max_in_flight = 1, coordinator_expires_at = clock_timestamp() - interval '1 second', provider_next_slot_at = clock_timestamp() - interval '1 second'").execute(&fixture.pool).await?;
    let draining = repo.partition_health(&key("provider")).await?.unwrap();
    assert_eq!(draining.partition.mode, PartitionMode::Draining);
    assert_eq!(draining.coordinator_status, CoordinatorStatus::Expired);
    assert_eq!(
        (
            draining.partition.in_flight,
            draining.partition.max_in_flight
        ),
        (2, 1)
    );
    assert_eq!(
        draining.dispatch_blockers,
        [
            PartitionDispatchBlock::ProviderConcurrency,
            PartitionDispatchBlock::UnstartedCapacity
        ]
    );
    sqlx::query("UPDATE scheduler_partitions SET in_flight = 0, unstarted = 0, coordinator_owner = NULL, coordinator_expires_at = NULL").execute(&fixture.pool).await?;
    let unowned = repo.partition_health(&key("provider")).await?.unwrap();
    assert_eq!(unowned.coordinator_status, CoordinatorStatus::Unowned);
    assert_eq!(
        unowned.partition.coordinator_fence,
        Some(SchedulerFence::new(7)?)
    );
    // No blockers is not a proof of an eligible queue: this fixture has no jobs.
    assert!(unowned.dispatch_blockers.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn health_reads_without_row_locks_and_in_read_only_transactions()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused'")
        .execute(&mut *tx)
        .await?;
    let observed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        repo.partition_health(&key("provider")),
    )
    .await??
    .unwrap();
    assert_eq!(observed.partition.mode, PartitionMode::Active);
    tx.rollback().await?;
    let mut connections = Vec::new();
    for _ in 0..4 {
        let mut connection = fixture.pool.acquire().await?;
        sqlx::query("SET default_transaction_read_only = on")
            .execute(&mut *connection)
            .await?;
        connections.push(connection);
    }
    drop(connections);
    assert_eq!(
        repo.partition_health(&key("provider"))
            .await?
            .unwrap()
            .partition,
        observed.partition
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn health_refuses_invalid_metadata_and_sanitizes_storage_errors()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_partitions SET coordinator_owner = 'coordinator', coordinator_expires_at = clock_timestamp() + interval '1 hour'").execute(&fixture.pool).await?;
    assert_eq!(
        repo.partition_health(&key("provider")).await,
        Err(InspectionError::InconsistentState)
    );
    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_owner = NULL, coordinator_expires_at = NULL",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query("ALTER TABLE scheduler_partitions DROP CONSTRAINT scheduler_partitions_concurrency_version_check").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_concurrency_version = 0")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.partition_health(&key("provider")).await,
        Err(InspectionError::InconsistentState)
    );
    sqlx::query("DROP TABLE scheduler_partitions CASCADE")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.partition_health(&key("provider")).await,
        Err(InspectionError::Unavailable)
    );
    Ok(())
}
