mod support {
    pub mod postgres;
}

use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ApplicationReferenceId, ClaimTiming, ClaimedJob, EffectiveUserId, JobCost, JobId, JobPayload,
    LeaseToken, NamespaceId, NewJob, PartitionKey, ProviderId, RetryError, RetryOutcome,
    RetryPolicy, RetryRepository, StartedAttempt, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{PostgresRetryRepository, migrate_postgres};

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn worker_retry_releases_lease_once_without_advancing_fifo()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        2,
        Duration::from_secs(10),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 2)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 2, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 3, 1, 1, 2)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, handoff_expires_at, attempt_started_at, previous_attempts) VALUES ('job-1', 'sample', 'tenant', 'provider', 'user', 1, 'request-1', 1, 'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', 'worker', 'token-1', clock_timestamp(), clock_timestamp() + interval '5 minutes', clock_timestamp() + interval '1 minute', clock_timestamp(), 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, expires_at) VALUES ('job-2', 'sample', 'tenant', 'provider', 'user', 2, 'request-2', 1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')").execute(&fixture.pool).await?;
    let claim = ClaimedJob {
        job: NewJob {
            id: JobId::new("job-1")?,
            partition: PartitionKey::new(
                NamespaceId::new("sample")?,
                TenantId::new("tenant")?,
                ProviderId::new("provider")?,
            ),
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new("request-1")?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        },
        worker: WorkerId::new("worker")?,
        lease_token: LeaseToken::new("token-1")?,
        lease_expires_at: SystemTime::now() + Duration::from_secs(300),
        handoff_expires_at: SystemTime::now() + Duration::from_secs(60),
        previous_attempts: 0,
    };
    let attempt = StartedAttempt::from_committed_start(claim)?;
    let repo = PostgresRetryRepository::new(fixture.pool.clone());
    let policy = RetryPolicy::new(2)?;
    assert_eq!(
        repo.schedule_retry(&attempt, policy, Duration::from_nanos(1))
            .await,
        Err(RetryError::InvalidDelay)
    );
    assert_eq!(
        repo.schedule_retry(&attempt, RetryPolicy::new(1)?, Duration::from_secs(30))
            .await?,
        RetryOutcome::AttemptsExhausted
    );
    assert_eq!(
        repo.schedule_retry(&attempt, policy, Duration::from_micros(i64::MAX as u64))
            .await?,
        RetryOutcome::BusinessDeadlineElapsed
    );
    // Consuming the last version on a retry would leave the job unable
    // to expire or complete. Preserve the lease and permit instead.
    sqlx::query("UPDATE scheduler_jobs SET transition_version=$1 WHERE job_id='job-1'")
        .bind(i64::MAX - 1)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.schedule_retry(&attempt, policy, Duration::from_secs(1))
            .await,
        Err(RetryError::VersionExhausted)
    );
    sqlx::query("UPDATE scheduler_jobs SET transition_version=0 WHERE job_id='job-1'")
        .execute(&fixture.pool)
        .await?;
    let (a, b) = tokio::join!(
        repo.schedule_retry(&attempt, policy, Duration::from_secs(30)),
        repo.schedule_retry(&attempt, policy, Duration::from_secs(30))
    );
    assert!(matches!(
        (a?, b?),
        (RetryOutcome::Scheduled, RetryOutcome::StaleLease)
            | (RetryOutcome::StaleLease, RetryOutcome::Scheduled)
    ));
    let job: (String, Option<String>, i32, i64, bool) = sqlx::query_as("SELECT state, lease_token, previous_attempts, transition_version, ready_at > clock_timestamp() FROM scheduler_jobs WHERE job_id = 'job-1'").fetch_one(&fixture.pool).await?;
    assert_eq!(job, ("retry_wait".into(), None, 1, 1, true));
    let queue: (Option<i64>, i64) = sqlx::query_as("SELECT head_sequence, pending_count FROM scheduler_user_queues WHERE effective_user = 'user'").fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (Some(1), 2));
    let counts: (i64, i32, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (2, 0, 2));
    let audit: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action = 'worker_retry'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(audit, 1);
    // Due retry heads re-enter the same fenced selection and claim path.
    use wdrr_scheduler_core::{
        AttemptStartOutcome, AttemptStartRepository, ClaimOutcome, ClaimRepository, CoordinatorId,
        CoordinatorRepository, ExecutionTiming, HandoffLimits, ProviderLimits,
        RingPreparationOutcome, RingPreparationRepository,
    };
    use wdrr_scheduler_postgres::{
        PostgresAttemptStartRepository, PostgresClaimRepository, PostgresCoordinatorRepository,
        PostgresRingPreparationRepository,
    };
    let partition = &attempt.claim().job.partition;
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    assert!(!matches!(
        ring.prepare(
            partition,
            &owner,
            fence,
            NonZeroU16::new(1).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap()
        )
        .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-1'").execute(&fixture.pool).await?;
    let candidate = match ring
        .prepare(
            partition,
            &owner,
            fence,
            NonZeroU16::new(1).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    {
        RingPreparationOutcome::Candidate(candidate) => candidate,
        other => panic!("expected due retry candidate: {other:?}"),
    };
    let claiming = PostgresClaimRepository::new(fixture.pool.clone());
    let worker = WorkerId::new("next-worker")?;
    let token = LeaseToken::new("token-2")?;
    // Revalidate readiness after provisional selection; a later delay must win.
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() + interval '1 hour' WHERE job_id = 'job-1'").execute(&fixture.pool).await?;
    assert_eq!(
        claiming
            .claim(
                partition,
                &owner,
                fence,
                &candidate,
                &worker,
                &token,
                ClaimTiming::new(timing, handoff).unwrap()
            )
            .await?,
        ClaimOutcome::StaleCandidate
    );
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-1'").execute(&fixture.pool).await?;
    let resumed = match claiming
        .claim(
            partition,
            &owner,
            fence,
            &candidate,
            &worker,
            &token,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    {
        ClaimOutcome::Claimed(claim) => claim,
        other => panic!("expected fenced retry claim: {other:?}"),
    };
    assert_eq!(resumed.previous_attempts, 1);
    assert_eq!(resumed.job.id.as_str(), "job-1");
    let counts: (i64, i32, i32, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (2, 1, 1, 2));
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    assert_eq!(
        start.start(attempt.claim()).await?,
        AttemptStartOutcome::StaleLease
    );
    let resumed_attempt = match start.start(&resumed).await? {
        AttemptStartOutcome::Started(attempt) => attempt,
        other => panic!("expected next authorized attempt: {other:?}"),
    };
    assert_eq!(resumed_attempt.attempt_number().get(), 2);
    Ok(())
}
