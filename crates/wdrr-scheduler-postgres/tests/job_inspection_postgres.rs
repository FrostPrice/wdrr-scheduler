mod support {
    pub mod postgres;
}
use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AdmissionRepository, ApplicationReferenceId, EffectiveUserId, JobCost, JobId,
    JobInspectionRepository, JobPayload, NamespaceId, NewJob, PartitionKey, ProviderId,
    StoredJobState, TenantId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresInspectionRepository, migrate_postgres,
};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for id in ["first", "second"] {
        admission
            .admit(&NewJob {
                id: JobId::new(id)?,
                partition: PartitionKey::new(
                    NamespaceId::new("sample")?,
                    TenantId::new("tenant")?,
                    ProviderId::new("provider")?,
                ),
                effective_user: EffectiveUserId::new("user")?,
                original_user: None,
                application_reference: ApplicationReferenceId::new("request")?,
                cost: JobCost::new(1)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![9],
                },
                expires_at: SystemTime::now() + Duration::from_secs(3600),
            })
            .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn job_inspection_reports_fifo_and_all_unleased_states_without_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    assert!(repository.job(&JobId::new("missing")?).await?.is_none());
    let first = repository.job(&JobId::new("first")?).await?.unwrap();
    let second = repository.job(&JobId::new("second")?).await?.unwrap();
    assert_eq!(first.sequence, 1);
    assert_eq!(second.sequence, 2);
    assert!(first.is_queue_head);
    assert!(!second.is_queue_head);
    assert_eq!(first.attempt_count, 0);
    assert_eq!(first.transition_version, 0);
    assert!(first.lease.is_none());
    assert!(first.admitted_at <= first.expires_at);
    for (value, expected) in [
        ("pending", StoredJobState::Pending),
        ("retry_wait", StoredJobState::RetryWait),
        ("succeeded", StoredJobState::Succeeded),
        ("failed", StoredJobState::Failed),
        ("expired", StoredJobState::Expired),
        ("cancelled", StoredJobState::Cancelled),
        ("sidelined", StoredJobState::Sidelined),
    ] {
        sqlx::query("UPDATE scheduler_jobs SET state = $1 WHERE job_id = 'second'")
            .bind(value)
            .execute(&fixture.pool)
            .await?;
        let summary = repository.job(&JobId::new("second")?).await?.unwrap();
        assert_eq!(summary.state, expected);
        assert!(!summary.is_queue_head);
        assert!(summary.lease.is_none());
    }
    let counters: (i64, i64, i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), (SELECT pending_count FROM scheduler_partitions), (SELECT pending_count FROM scheduler_user_queues), (SELECT count(*) FROM scheduler_audit)").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (2, 2, 2, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn inspection_retains_expired_started_lease_metadata_without_token()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', lease_token = 'synthetic-secret-token', claimed_at = clock_timestamp() - interval '3 minutes', lease_expires_at = clock_timestamp() - interval '1 minute', handoff_expires_at = clock_timestamp() - interval '2 minutes', max_lease_expires_at = clock_timestamp() + interval '1 minute', attempt_started_at = clock_timestamp() - interval '2 minutes', previous_attempts = 1, cancellation_requested = true, transition_version = 2 WHERE job_id = 'first'").execute(&fixture.pool).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let summary = repository.job(&JobId::new("first")?).await?.unwrap();
    assert_eq!(summary.state, StoredJobState::Leased);
    assert_eq!(summary.attempt_count, 1);
    assert_eq!(summary.transition_version, 2);
    assert!(summary.cancellation_requested);
    let lease = summary.lease.as_ref().unwrap();
    assert_eq!(lease.worker.as_str(), "worker");
    assert!(lease.expires_at < SystemTime::now());
    assert!(lease.attempt_started_at.is_some());
    assert!(lease.max_expires_at.is_some());
    assert!(!format!("{summary:?}").contains("synthetic-secret-token"));
    sqlx::query("UPDATE scheduler_jobs SET attempt_started_at = NULL, previous_attempts = 0 WHERE job_id = 'first'").execute(&fixture.pool).await?;
    assert!(
        repository
            .job(&JobId::new("first")?)
            .await?
            .unwrap()
            .lease
            .unwrap()
            .attempt_started_at
            .is_none()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn job_inspection_works_with_read_only_database_transactions()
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
    assert!(repository.job(&JobId::new("first")?).await?.is_some());
    assert!(
        sqlx::query("UPDATE scheduler_jobs SET transition_version = transition_version + 1")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
    Ok(())
}
