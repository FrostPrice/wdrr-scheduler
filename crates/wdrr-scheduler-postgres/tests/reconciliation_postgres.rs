mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    EffectiveUserId, NamespaceId, PartitionKey, ProviderId, ReconciliationLimit,
    ReconciliationRepository, TenantId,
};
use wdrr_scheduler_postgres::{PostgresReconciliationRepository, migrate_postgres};

fn partition() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 3)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 3)",
    ).execute(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'user', 4, 1, 1, 3), \
         ('sample', 'tenant', 'provider', 'empty', 1, NULL, 1, 0)",
    )
    .execute(&fixture.pool)
    .await?;
    for sequence in 1_i64..=3 {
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
async fn bounded_reconciliation_distinguishes_incomplete_from_consistent()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresReconciliationRepository::new(fixture.pool.clone());
    let user = EffectiveUserId::new("user")?;
    let incomplete = repository
        .check_queue(&partition(), &user, ReconciliationLimit::new(2)?)
        .await?
        .unwrap();
    assert_eq!(incomplete.stored_pending, 3);
    assert_eq!(incomplete.observed_pending, 3);
    assert!(!incomplete.complete);
    assert_eq!(incomplete.pending_matches(), None);
    assert!(incomplete.head_matches());
    assert!(!incomplete.is_consistent());

    let exact = repository
        .check_queue(&partition(), &user, ReconciliationLimit::new(3)?)
        .await?
        .unwrap();
    assert_eq!(exact.observed_pending, 3);
    assert!(exact.complete);
    assert!(exact.is_consistent());
    let empty = repository
        .check_queue(
            &partition(),
            &EffectiveUserId::new("empty")?,
            ReconciliationLimit::new(1)?,
        )
        .await?
        .unwrap();
    assert!(empty.is_consistent());
    assert_eq!(empty.observed_head_sequence, None);
    assert_eq!(
        repository
            .check_queue(
                &partition(),
                &EffectiveUserId::new("missing")?,
                ReconciliationLimit::new(1)?
            )
            .await?,
        None
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn reconciliation_reports_head_and_count_drift_without_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresReconciliationRepository::new(fixture.pool.clone());
    let user = EffectiveUserId::new("user")?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 2 WHERE effective_user = 'user'")
        .execute(&fixture.pool)
        .await?;
    let count_only = repository
        .check_queue(&partition(), &user, ReconciliationLimit::new(3)?)
        .await?
        .unwrap();
    assert_eq!(count_only.pending_matches(), Some(false));
    assert!(count_only.head_matches());
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 3 WHERE effective_user = 'user'")
        .execute(&fixture.pool)
        .await?;
    // Simulate a terminal transition that failed to maintain the queue row.
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'job-1'")
        .execute(&fixture.pool)
        .await?;
    let report = repository
        .check_queue(&partition(), &user, ReconciliationLimit::new(3)?)
        .await?
        .unwrap();
    assert!(report.complete);
    assert_eq!(report.stored_pending, 3);
    assert_eq!(report.observed_pending, 2);
    assert_eq!(report.stored_head_sequence, Some(1));
    assert_eq!(report.observed_head_sequence, Some(2));
    assert_eq!(report.pending_matches(), Some(false));
    assert!(!report.head_matches());
    let stored: (i64, i64) = sqlx::query_as("SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'")
        .fetch_one(&fixture.pool).await?;
    assert_eq!(stored, (3, 1));
    Ok(())
}
