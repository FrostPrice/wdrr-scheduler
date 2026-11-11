mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, EffectiveUserId, ErrorCode, NamespaceId, PartitionKey, ProviderId, QueueRepairCommand,
    QueueRepairError, QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit, TenantId,
};
use wdrr_scheduler_postgres::{PostgresQueueRepairRepository, migrate_postgres};

fn command(limit: u16) -> QueueRepairCommand {
    QueueRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("queue-drift").unwrap(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 2)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 2)",
    ).execute(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'user', 3, 2, 1, 2, 1, true)",
    )
    .execute(&fixture.pool)
    .await?;
    for sequence in 1_i64..=2 {
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, \
             payload_bytes, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', 'user', \
             $2, $1, 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')",
        )
        .bind(format!("job-{sequence}"))
        .bind(sequence)
        .execute(&fixture.pool)
        .await?;
    }
    Ok(())
}

async fn queue(fixture: &PostgresFixture) -> (i64, Option<i64>, i64, bool) {
    sqlx::query_as("SELECT pending_count, head_sequence, deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'user'")
        .fetch_one(&fixture.pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repairs_counter_and_head_atomically_with_serialized_retries()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 1")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    let cmd = command(2);
    let (a, b) = tokio::join!(repository.repair_queue(&cmd), repository.repair_queue(&cmd));
    let outcomes = [a?, b?];
    assert!(outcomes.contains(&QueueRepairOutcome::Repaired {
        previous: wdrr_scheduler_core::QueueRepairValues {
            pending: 1,
            head: Some(2)
        },
        corrected: wdrr_scheduler_core::QueueRepairValues {
            pending: 2,
            head: Some(1)
        },
    }));
    assert!(outcomes.contains(&QueueRepairOutcome::AlreadyCorrect));
    assert_eq!(queue(&fixture).await, (2, Some(1), 0, false));
    let audit: (i64, i64, i64, i64, String, String) = sqlx::query_as(
        "SELECT previous_queue_pending, corrected_queue_pending, previous_queue_head, corrected_queue_head, actor, reason FROM scheduler_audit"
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(audit, (1, 2, 2, 1, "operator".into(), "queue-drift".into()));
    let totals: (i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_partitions), (SELECT pending_count FROM scheduler_capacity)").fetch_one(&fixture.pool).await?;
    assert_eq!(totals, (2, 2));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn counter_only_preserves_credit_and_empty_queue_clears_head()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 1, head_sequence = 1")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    assert!(matches!(
        repository.repair_queue(&command(2)).await?,
        QueueRepairOutcome::Repaired { .. }
    ));
    assert_eq!(queue(&fixture).await, (2, Some(1), 1, true));
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded'")
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        repository.repair_queue(&command(2)).await?,
        QueueRepairOutcome::Repaired { .. }
    ));
    assert_eq!(queue(&fixture).await, (0, None, 0, false));
    sqlx::query("UPDATE scheduler_jobs SET state = 'pending'")
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        repository.repair_queue(&command(2)).await?,
        QueueRepairOutcome::Repaired { .. }
    ));
    assert_eq!(queue(&fixture).await, (2, Some(1), 0, false));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn refuses_budget_quota_and_missing_scope_without_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository.repair_queue(&command(1)).await?,
        QueueRepairOutcome::Incomplete
    );
    sqlx::query("UPDATE scheduler_partitions SET max_user_pending = 1")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository.repair_queue(&command(2)).await?,
        QueueRepairOutcome::ExceedsLimits
    );
    let mut missing = command(2);
    missing.effective_user = EffectiveUserId::new("absent")?;
    assert_eq!(
        repository.repair_queue(&missing).await?,
        QueueRepairOutcome::NotFound
    );
    missing.partition.provider = ProviderId::new("absent")?;
    assert_eq!(
        repository.repair_queue(&missing).await?,
        QueueRepairOutcome::NotFound
    );
    assert_eq!(queue(&fixture).await, (2, Some(2), 1, true));
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_failure_rolls_back_both_values() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 1")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository.repair_queue(&command(2)).await,
        Err(QueueRepairError::Unavailable)
    );
    assert_eq!(queue(&fixture).await, (1, Some(2), 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn migration_replays_and_audit_constraint_rejects_missing_values()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261111000000_record_queue_state_repair.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    migrate_postgres(&fixture.pool).await?;
    let definition: String = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'scheduler_audit_queue_repair_values_check'").fetch_one(&fixture.pool).await?;
    assert!(definition.contains("IS DISTINCT FROM"));
    assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, actor, action, reason) VALUES ('sample', 'tenant', 'provider', 'user', 'operator', 'queue-state-repaired', 'drift')").execute(&fixture.pool).await.is_err());
    assert_eq!(queue(&fixture).await, (2, Some(2), 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn recounts_after_a_normal_writer_commits() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    let repair = tokio::spawn(async move { repository.repair_queue(&command(2)).await });
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'job-1'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 1")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert_eq!(repair.await??, QueueRepairOutcome::AlreadyCorrect);
    assert_eq!(queue(&fixture).await, (1, Some(2), 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn counts_expired_leases_and_waiting_retries_without_changing_jobs()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query(
        "UPDATE scheduler_user_queues SET head_sequence = 1, pending_count = 1, held = true",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_token = 'token', lease_owner = 'worker', claimed_at = clock_timestamp() - interval '3 minutes', lease_expires_at = clock_timestamp() - interval '1 minute', handoff_expires_at = clock_timestamp() - interval '2 minutes' WHERE job_id = 'job-1'").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'retry_wait', ready_at = clock_timestamp() + interval '1 hour' WHERE job_id = 'job-2'").execute(&fixture.pool).await?;
    let repository = PostgresQueueRepairRepository::new(fixture.pool.clone());
    assert!(matches!(
        repository.repair_queue(&command(2)).await?,
        QueueRepairOutcome::Repaired { .. }
    ));
    assert_eq!(queue(&fixture).await, (2, Some(1), 1, true));
    let states: Vec<String> =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs ORDER BY user_sequence")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(states, ["leased", "retry_wait"]);
    let held: bool = sqlx::query_scalar("SELECT held FROM scheduler_user_queues")
        .fetch_one(&fixture.pool)
        .await?;
    assert!(held);
    Ok(())
}
