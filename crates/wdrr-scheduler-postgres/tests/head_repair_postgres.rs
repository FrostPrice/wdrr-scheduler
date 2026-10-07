mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, EffectiveUserId, ErrorCode, HeadRepairCommand, HeadRepairError, HeadRepairOutcome,
    HeadRepairRepository, NamespaceId, PartitionKey, ProviderId, ReconciliationLimit, TenantId,
};
use wdrr_scheduler_postgres::{PostgresHeadRepairRepository, migrate_postgres};

fn command(limit: u16) -> HeadRepairCommand {
    HeadRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("head-drift").unwrap(),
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

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repairs_only_head_and_credit_once_with_audit() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresHeadRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository.repair_head(&command(2)).await?,
        HeadRepairOutcome::Repaired {
            previous: 2,
            corrected: 1
        }
    );
    assert_eq!(
        repository.repair_head(&command(2)).await?,
        HeadRepairOutcome::AlreadyCorrect
    );
    let queue: (i64, Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT pending_count, head_sequence, deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'user'"
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (2, Some(1), 0, false));
    let totals: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT pending_count FROM scheduler_partitions), \
         (SELECT pending_count FROM scheduler_capacity)",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(totals, (2, 2));
    let audit: (String, String, String, String, i64, i64) = sqlx::query_as(
        "SELECT effective_user, actor, action, reason, \
                       previous_head_sequence, corrected_head_sequence FROM scheduler_audit",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        audit,
        (
            "user".into(),
            "operator".into(),
            "queue-head-repaired".into(),
            "head-drift".into(),
            2,
            1
        )
    );
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn refuses_incomplete_and_count_drift_without_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresHeadRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository.repair_head(&command(1)).await?,
        HeadRepairOutcome::Incomplete
    );
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'job-1'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository.repair_head(&command(2)).await?,
        HeadRepairOutcome::CountMismatch {
            stored: 2,
            observed: 1
        }
    );
    let queue: (Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT head_sequence, deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'user'"
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (Some(2), 1, true));
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_failure_rolls_back_head_repair() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresHeadRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository.repair_head(&command(2)).await,
        Err(HeadRepairError::Unavailable)
    );
    let queue: (Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT head_sequence, deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'user'"
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (Some(2), 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repair_rechecks_after_a_partition_locked_head_change()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let mut tx = fixture.pool.begin().await?;
    sqlx::query(
        "SELECT 1 FROM scheduler_partitions WHERE namespace = 'sample' \
         AND tenant = 'tenant' AND provider = 'provider' FOR UPDATE",
    )
    .fetch_one(&mut *tx)
    .await?;
    let repository = PostgresHeadRepairRepository::new(fixture.pool.clone());
    let repairing = tokio::spawn(async move { repository.repair_head(&command(2)).await });
    sqlx::query(
        "UPDATE scheduler_user_queues SET head_sequence = 1, deficit = 0, \
         visit_funded = false WHERE effective_user = 'user'",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    assert_eq!(repairing.await??, HeadRepairOutcome::AlreadyCorrect);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}
