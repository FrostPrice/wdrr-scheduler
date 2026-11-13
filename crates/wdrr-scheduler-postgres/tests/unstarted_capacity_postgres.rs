mod support {
    pub mod postgres;
}
use std::num::NonZeroU32;
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn command(value: u32) -> UnstartedCapacityCommand {
    UnstartedCapacityCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("handoff-tuning").unwrap(),
        max_unstarted: NonZeroU32::new(value).unwrap(),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 3, 2)").execute(&fixture.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cap_updates_serialize_audit_and_preserve_other_policy()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
    let cmd = command(1);
    let (a, b) = tokio::join!(
        repo.set_unstarted_capacity(&cmd),
        repo.set_unstarted_capacity(&cmd)
    );
    let results = [a?, b?];
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, UnstartedCapacityOutcome::Changed(_)))
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, UnstartedCapacityOutcome::AlreadyInRequestedState(_)))
            .count(),
        1
    );
    let snapshot = repo.unstarted_capacity(&cmd.partition).await?.unwrap();
    assert_eq!(
        snapshot,
        UnstartedCapacitySnapshot {
            max_unstarted: NonZeroU32::new(1).unwrap(),
            max_in_flight: NonZeroU32::new(3).unwrap(),
            unstarted: 0,
            in_flight: 0,
            version: 2
        }
    );
    assert!(matches!(
        repo.set_unstarted_capacity(&command(3)).await?,
        UnstartedCapacityOutcome::Changed(UnstartedCapacitySnapshot { version: 3, .. })
    ));
    let audits: Vec<(i64, i64, i64, i64, String, String)> = sqlx::query_as("SELECT previous_unstarted_capacity, corrected_unstarted_capacity, previous_unstarted_capacity_version, corrected_unstarted_capacity_version, actor, reason FROM scheduler_audit WHERE action = 'unstarted-capacity-changed' ORDER BY audit_id").fetch_all(&fixture.pool).await?;
    assert_eq!(
        audits,
        [
            (2, 1, 1, 2, "operator".into(), "handoff-tuning".into()),
            (1, 3, 2, 3, "operator".into(), "handoff-tuning".into())
        ]
    );
    let unchanged: (i32, i64, i64, i64, bool) = sqlx::query_as("SELECT max_in_flight, provider_concurrency_version, provider_rate_version, provider_start_interval_us, provider_next_slot_at IS NULL FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(unchanged, (3, 1, 1, 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cap_refusals_and_audit_failure_leave_state_intact()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
    assert_eq!(
        repo.set_unstarted_capacity(&command(4)).await?,
        UnstartedCapacityOutcome::AboveProviderConcurrency {
            maximum: NonZeroU32::new(3).unwrap()
        }
    );
    assert_eq!(
        repo.set_unstarted_capacity(&command(u32::MAX)).await,
        Err(UnstartedCapacityError::InvalidLimit)
    );
    let mut missing = command(1);
    missing.partition.provider = ProviderId::new("missing")?;
    assert_eq!(
        repo.set_unstarted_capacity(&missing).await?,
        UnstartedCapacityOutcome::NotFound
    );
    assert_eq!(repo.unstarted_capacity(&missing.partition).await?, None);
    sqlx::query("UPDATE scheduler_partitions SET in_flight = 2, unstarted = 2")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.set_unstarted_capacity(&command(1)).await?,
        UnstartedCapacityOutcome::BelowCurrentReservations { unstarted: 2 }
    );
    assert!(matches!(
        repo.set_unstarted_capacity(&command(2)).await?,
        UnstartedCapacityOutcome::AlreadyInRequestedState(_)
    ));
    sqlx::query("UPDATE scheduler_partitions SET unstarted_capacity_version = 9223372036854775807")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.set_unstarted_capacity(&command(3)).await,
        Err(UnstartedCapacityError::VersionExhausted)
    );
    assert!(matches!(
        repo.set_unstarted_capacity(&command(2)).await?,
        UnstartedCapacityOutcome::AlreadyInRequestedState(_)
    ));
    sqlx::query("UPDATE scheduler_partitions SET unstarted_capacity_version = 1")
        .execute(&fixture.pool)
        .await?;
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.set_unstarted_capacity(&command(3)).await,
        Err(UnstartedCapacityError::Unavailable)
    );
    let snapshot = repo
        .unstarted_capacity(&command(1).partition)
        .await?
        .unwrap();
    assert_eq!(
        (
            snapshot.max_unstarted.get(),
            snapshot.unstarted,
            snapshot.in_flight,
            snapshot.version
        ),
        (2, 2, 2, 1)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cap_setter_rechecks_current_concurrency_and_counts_under_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    for busy in [false, true] {
        let mut tx = fixture.pool.begin().await?;
        sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let repo = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
        let updating = tokio::spawn(async move {
            repo.set_unstarted_capacity(&command(if busy { 1 } else { 3 }))
                .await
        });
        if busy {
            sqlx::query("UPDATE scheduler_partitions SET in_flight = 2, unstarted = 2")
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query("UPDATE scheduler_partitions SET max_in_flight = 2")
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        assert_eq!(
            updating.await??,
            if busy {
                UnstartedCapacityOutcome::BelowCurrentReservations { unstarted: 2 }
            } else {
                UnstartedCapacityOutcome::AboveProviderConcurrency {
                    maximum: NonZeroU32::new(2).unwrap(),
                }
            }
        );
    }
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cap_inspection_works_with_read_only_connections_and_sanitizes_errors()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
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
        repo.unstarted_capacity(&command(1).partition)
            .await?
            .unwrap()
            .version,
        1
    );
    let mut connections = Vec::new();
    for _ in 0..4 {
        let mut connection = fixture.pool.acquire().await?;
        sqlx::query("SET default_transaction_read_only = off")
            .execute(&mut *connection)
            .await?;
        connections.push(connection);
    }
    drop(connections);
    sqlx::query("ALTER TABLE scheduler_partitions DROP CONSTRAINT scheduler_partitions_unstarted_capacity_version_check").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET unstarted_capacity_version = 0")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.unstarted_capacity(&command(1).partition).await,
        Err(InspectionError::InconsistentState)
    );
    assert_eq!(
        repo.set_unstarted_capacity(&command(1)).await,
        Err(UnstartedCapacityError::InconsistentState)
    );
    sqlx::query("DROP TABLE scheduler_partitions CASCADE")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.unstarted_capacity(&command(1).partition).await,
        Err(InspectionError::Unavailable)
    );
    assert_eq!(
        repo.set_unstarted_capacity(&command(1)).await,
        Err(UnstartedCapacityError::Unavailable)
    );
    Ok(())
}
