mod support {
    pub mod dispatch_deadline;
    pub mod postgres;
    pub mod release;
}

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use sqlx::Row;
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AdmissionError, AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, EffectiveUserId,
    JobCost, JobId, JobPayload, NamespaceId, NewJob, PartitionKey, ProviderId, TenantId,
};
use wdrr_scheduler_postgres::{
    GlobalCapacityProvision, PostgresAdmissionRepository, PostgresCapacityProvisioner,
    migrate_postgres,
};

fn job(id: &str, user: &str) -> NewJob {
    NewJob {
        id: JobId::new(id).unwrap(),
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant-1").unwrap(),
            ProviderId::new("provider-1").unwrap(),
        ),
        effective_user: EffectiveUserId::new(user).unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request-1").unwrap(),
        cost: JobCost::new(2).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1, 2, 3],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn admission_is_idempotent_fifo_and_quota_bounded() -> Result<(), Box<dyn std::error::Error>>
{
    let fixture = configured().await?;
    let repository = PostgresAdmissionRepository::new(fixture.pool.clone());
    let first = job("job-1", "user-1");
    let (left, right) = tokio::join!(repository.admit(&first), repository.admit(&first));
    assert!(matches!(
        (left?, right?),
        (AdmissionOutcome::Accepted, AdmissionOutcome::AlreadyPresent)
            | (AdmissionOutcome::AlreadyPresent, AdmissionOutcome::Accepted)
    ));
    let mut conflict = first.clone();
    conflict.cost = JobCost::new(3).unwrap();
    assert_eq!(
        repository.admit(&conflict).await,
        Err(AdmissionError::ConflictingJobId)
    );

    assert_eq!(
        repository.admit(&job("job-2", "user-1")).await?,
        AdmissionOutcome::Accepted
    );
    assert_eq!(
        repository.admit(&job("job-3", "user-1")).await,
        Err(AdmissionError::CapacityExceeded)
    );
    let user_two = job("job-3", "user-2");
    let user_three = job("job-4", "user-3");
    let (third, fourth) = tokio::join!(repository.admit(&user_two), repository.admit(&user_three));
    assert!(matches!(
        (third, fourth),
        (
            Ok(AdmissionOutcome::Accepted),
            Err(AdmissionError::CapacityExceeded)
        ) | (
            Err(AdmissionError::CapacityExceeded),
            Ok(AdmissionOutcome::Accepted)
        )
    ));
    assert_eq!(
        repository.admit(&first).await?,
        AdmissionOutcome::AlreadyPresent
    );

    let rows = sqlx::query(
        "SELECT job_id, user_sequence FROM scheduler_jobs WHERE effective_user = 'user-1' \
         ORDER BY user_sequence",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<String, _>("job_id"), "job-1");
    assert_eq!(rows[0].get::<i64, _>("user_sequence"), 1);
    assert_eq!(rows[1].get::<i64, _>("user_sequence"), 2);
    let queue = sqlx::query(
        "SELECT next_sequence, head_sequence, pending_count FROM scheduler_user_queues \
         WHERE effective_user = 'user-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(queue.get::<i64, _>("next_sequence"), 3);
    assert_eq!(queue.get::<i64, _>("head_sequence"), 1);
    assert_eq!(queue.get::<i64, _>("pending_count"), 2);
    let total: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(total, 3);

    let mut expired = job("expired", "user-4");
    expired.expires_at = SystemTime::UNIX_EPOCH;
    assert_eq!(
        repository.admit(&expired).await,
        Err(AdmissionError::Expired)
    );
    Ok(())
}

async fn configured() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let repository = PostgresAdmissionRepository::new(fixture.pool.clone());
    assert!(matches!(
        repository.admit(&job("unconfigured", "user-0")).await,
        Err(AdmissionError::Rejected { .. })
    ));
    PostgresCapacityProvisioner::new(fixture.pool.clone())
        .provision(GlobalCapacityProvision::new(3)?, "operator-1")
        .await?;
    assert!(matches!(
        repository.admit(&job("unconfigured", "user-0")).await,
        Err(AdmissionError::Rejected { .. })
    ));
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, \
         base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, \
         max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant-1', 'provider-1', 1, 'tenant', 1000, 2, 4, 4, 8, 16, 3, 2, 1000, 2, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    Ok(fixture)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn admission_rechecks_expiry_after_queue_lock_and_preserves_quota()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = configured().await?;
    let repo = PostgresAdmissionRepository::new(fixture.pool.clone());
    repo.admit(&job("first", "user")).await?;
    let (pool, cleanup) = support::release::gated_pool(&fixture).await?;
    let repo = PostgresAdmissionRepository::new(pool.clone());
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_user_queues FOR UPDATE")
        .execute(&mut *tx)
        .await?;
    let deadline: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT clock_timestamp() + interval '1 second'")
            .fetch_one(&mut *tx)
            .await?;
    let mut request = job("waiting", "user");
    request.expires_at = deadline.into();
    let pending = tokio::spawn(async move { repo.admit(&request).await });
    support::postgres::wait_for_lock_waiter(&mut tx).await?;
    sqlx::query("SELECT pg_sleep_until($1)")
        .bind(deadline)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let result = pending.await?;
    // Probe all three locks before SQLx can flush a rollback queued by Drop.
    let state = sqlx::query_as::<_, (i64, i64, i64, i64, i64)>(
        "SELECT c.pending_count, p.pending_count, q.pending_count, q.next_sequence, \
         (SELECT count(*) FROM scheduler_jobs) FROM scheduler_capacity c \
         CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_user_queues q \
         FOR UPDATE OF c, p, q NOWAIT",
    )
    .fetch_one(&fixture.pool)
    .await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(result, Err(AdmissionError::Expired));
    assert_eq!(state?, (1, 1, 1, 2, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn admission_rolls_back_if_deadline_passes_during_capacity_write()
-> Result<(), Box<dyn std::error::Error>> {
    let f = configured().await?;
    support::dispatch_deadline::delay_write(
        &f,
        "pending_count ON scheduler_capacity",
        "(SELECT expires_at FROM scheduler_jobs)",
    )
    .await?;
    let mut request = job("waiting", "user");
    let deadline: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT clock_timestamp() + interval '500 milliseconds'")
            .fetch_one(&f.pool)
            .await?;
    request.expires_at = deadline.into();
    let repo = PostgresAdmissionRepository::new(f.pool.clone());
    assert_eq!(repo.admit(&request).await, Err(AdmissionError::Expired));
    assert_eq!(support::dispatch_deadline::waits(&f).await?, 1);
    let state: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT c.pending_count, p.pending_count, (SELECT count(*) FROM scheduler_user_queues),
         (SELECT count(*) FROM scheduler_jobs) FROM scheduler_capacity c CROSS JOIN scheduler_partitions p",
    ).fetch_one(&f.pool).await?;
    assert_eq!(state, (0, 0, 0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn new_deadlines_must_be_inspectable_but_duplicates_still_compare()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = configured().await?;
    let repo = PostgresAdmissionRepository::new(fixture.pool.clone());
    let mut request = job("edge", "user");
    request.expires_at = SystemTime::UNIX_EPOCH + Duration::from_secs(253_402_300_800);
    assert!(
        matches!(repo.admit(&request).await, Err(AdmissionError::Rejected { code })
        if code.as_str() == "deadline-out-of-range")
    );
    let mut valid = request.clone();
    valid.expires_at -= Duration::from_micros(1);
    assert_eq!(repo.admit(&valid).await?, AdmissionOutcome::Accepted);
    assert_eq!(
        repo.admit(&request).await,
        Err(AdmissionError::ConflictingJobId)
    );
    let sequence: i64 = sqlx::query_scalar(
        "UPDATE scheduler_jobs SET expires_at='10000-01-01 UTC' RETURNING user_sequence",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(sequence, 1);
    assert_eq!(
        repo.admit(&request).await?,
        AdmissionOutcome::AlreadyPresent
    );
    Ok(())
}
