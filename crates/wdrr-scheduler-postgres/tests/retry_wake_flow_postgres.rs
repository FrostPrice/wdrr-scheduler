mod support {
    pub mod postgres;
}
use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn command(version: u64) -> RetryWakeCommand {
    RetryWakeCommand {
        job_id: JobId::new("first").unwrap(),
        expected_transition_version: TransitionVersion::new(version).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("provider-recovered").unwrap(),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 2, 2, 2, 16, 10, 10, 1, 2, 2)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for id in ["first", "second"] {
        admission
            .admit(&NewJob {
                id: JobId::new(id)?,
                partition: key(),
                effective_user: EffectiveUserId::new("user")?,
                original_user: None,
                application_reference: ApplicationReferenceId::new("request")?,
                cost: JobCost::new(1)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![],
                },
                expires_at: SystemTime::now() + Duration::from_secs(7200),
            })
            .await?;
    }
    Ok(())
}
async fn claim(
    fixture: &PostgresFixture,
    token: &str,
) -> Result<Box<ClaimedJob>, Box<dyn std::error::Error>> {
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
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let candidate = match PostgresRingPreparationRepository::new(fixture.pool.clone())
        .prepare(
            &partition,
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            timing,
            handoff,
        )
        .await?
    {
        RingPreparationOutcome::Candidate(c) => c,
        other => panic!("unexpected preparation: {other:?}"),
    };
    match PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &partition,
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new(token)?,
            timing,
            handoff,
        )
        .await?
    {
        ClaimOutcome::Claimed(c) => Ok(c),
        other => panic!("unexpected claim: {other:?}"),
    }
}
async fn start(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
) -> Result<Box<StartedAttempt>, Box<dyn std::error::Error>> {
    match PostgresAttemptStartRepository::new(fixture.pool.clone())
        .start(claim)
        .await?
    {
        AttemptStartOutcome::Started(a) => Ok(a),
        other => panic!("unexpected attempt start: {other:?}"),
    }
}
async fn retry(
    fixture: &PostgresFixture,
    attempt: &StartedAttempt,
) -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        PostgresRetryRepository::new(fixture.pool.clone())
            .schedule_retry(attempt, RetryPolicy::new(3)?, Duration::from_secs(3600))
            .await?,
        RetryOutcome::Scheduled
    );
    Ok(())
}
async fn finish(
    fixture: &PostgresFixture,
    attempt: &StartedAttempt,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(matches!(
        PostgresTerminalCompletionRepository::new(fixture.pool.clone())
            .complete_success(
                attempt,
                &SuccessEvent {
                    event_type: EventType::new("job.succeeded")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![]
                },
                OutboxLimits::new(16)?
            )
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_resumes_a_real_retry_without_overtaking_fifo_or_reusing_an_old_cycle()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let first = claim(&fixture, "first-attempt").await?;
    let attempt = start(&fixture, &first).await?;
    retry(&fixture, &attempt).await?;
    let inspection = PostgresInspectionRepository::new(fixture.pool.clone());
    let before = inspection.job(&JobId::new("first")?).await?.unwrap();
    assert_eq!(
        (before.state, before.attempt_count),
        (StoredJobState::RetryWait, 1)
    );
    let first_cycle = before.transition_version;
    assert!(first_cycle > 0);
    let blocked = inspection
        .queue_dispatch(&key(), &EffectiveUserId::new("user")?)
        .await?
        .unwrap();
    assert!(
        blocked
            .blockers
            .contains(&QueueDispatchBlock::NotYetAvailable)
    );
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    assert!(matches!(
        repo.wake_retry(&command(first_cycle)).await?,
        RetryWakeOutcome::Woken { .. }
    ));
    let after = inspection.job(&JobId::new("first")?).await?.unwrap();
    assert_eq!(
        (
            after.state,
            after.attempt_count,
            after.transition_version,
            after.sequence
        ),
        (
            before.state,
            before.attempt_count,
            before.transition_version,
            before.sequence
        )
    );
    assert_eq!(after.lease, None);
    assert!(
        !inspection
            .queue_dispatch(&key(), &EffectiveUserId::new("user")?)
            .await?
            .unwrap()
            .blockers
            .contains(&QueueDispatchBlock::NotYetAvailable)
    );
    let second_attempt = claim(&fixture, "second-attempt").await?;
    assert_eq!(second_attempt.job.id, JobId::new("first")?);
    assert_ne!(second_attempt.lease_token, first.lease_token);
    assert_eq!(second_attempt.previous_attempts, 1);
    let claimed_version = inspection
        .job(&JobId::new("first")?)
        .await?
        .unwrap()
        .transition_version;
    assert_eq!(
        repo.wake_retry(&command(first_cycle)).await?,
        RetryWakeOutcome::StaleVersion {
            current: claimed_version
        }
    );
    let attempt = start(&fixture, &second_attempt).await?;
    retry(&fixture, &attempt).await?;
    let next_cycle = inspection.job(&JobId::new("first")?).await?.unwrap();
    assert!(next_cycle.transition_version > first_cycle);
    assert_eq!(
        repo.wake_retry(&command(first_cycle)).await?,
        RetryWakeOutcome::StaleVersion {
            current: next_cycle.transition_version
        }
    );
    assert_eq!(
        inspection
            .job(&JobId::new("first")?)
            .await?
            .unwrap()
            .ready_at,
        next_cycle.ready_at
    );
    assert!(matches!(
        repo.wake_retry(&command(next_cycle.transition_version))
            .await?,
        RetryWakeOutcome::Woken { .. }
    ));
    let third_attempt = claim(&fixture, "third-attempt").await?;
    assert_eq!(third_attempt.job.id, JobId::new("first")?);
    assert_eq!(third_attempt.previous_attempts, 2);
    let attempt = start(&fixture, &third_attempt).await?;
    finish(&fixture, &attempt).await?;
    let tail = claim(&fixture, "tail").await?;
    assert_eq!(tail.job.id, JobId::new("second")?);
    let attempt = start(&fixture, &tail).await?;
    finish(&fixture, &attempt).await?;
    let counters: (i64, i32, i32, i64, i64, i64) = sqlx::query_as("SELECT pending_count, in_flight, unstarted, (SELECT pending_count FROM scheduler_capacity), (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit WHERE action = 'retry-woken') FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (0, 0, 0, 0, 2, 2));
    let completed = inspection.job(&JobId::new("first")?).await?.unwrap();
    assert_eq!(
        (completed.attempt_count, completed.state),
        (3, StoredJobState::Succeeded)
    );
    assert!(completed.transition_version > next_cycle.transition_version);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn waking_a_held_paused_retry_does_not_release_operational_gates()
-> Result<(), Box<dyn std::error::Error>> {
    let (timing, handoff) = support::postgres::dispatch_limits();
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let first = claim(&fixture, "initial").await?;
    let attempt = start(&fixture, &first).await?;
    retry(&fixture, &attempt).await?;
    let observed_version = PostgresInspectionRepository::new(fixture.pool.clone())
        .job(&JobId::new("first")?)
        .await?
        .unwrap()
        .transition_version;
    let hold = QueueHoldCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user")?,
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("maintenance")?,
    };
    PostgresQueueHoldRepository::new(fixture.pool.clone())
        .set_held(&hold, true)
        .await?;
    let mut pause = PartitionPauseCommand {
        partition: key(),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("maintenance")?,
        paused: true,
    };
    let pause_repo = PostgresPartitionPauseRepository::new(fixture.pool.clone());
    pause_repo.set_paused(&pause).await?;
    assert!(matches!(
        PostgresRetryWakeRepository::new(fixture.pool.clone())
            .wake_retry(&command(observed_version))
            .await?,
        RetryWakeOutcome::Woken { .. }
    ));
    let inspection = PostgresInspectionRepository::new(fixture.pool.clone());
    let blocked = inspection
        .queue_dispatch(&key(), &EffectiveUserId::new("user")?)
        .await?
        .unwrap();
    assert!(
        blocked
            .blockers
            .contains(&QueueDispatchBlock::PartitionInactive)
    );
    assert!(blocked.blockers.contains(&QueueDispatchBlock::QueueHeld));
    assert!(
        !blocked
            .blockers
            .contains(&QueueDispatchBlock::NotYetAvailable)
    );
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    assert_eq!(
        ring.prepare(
            &key(),
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            timing,
            handoff
        )
        .await?,
        RingPreparationOutcome::PartitionUnavailable
    );
    pause.paused = false;
    pause_repo.set_paused(&pause).await?;
    assert_eq!(
        ring.prepare(
            &key(),
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            timing,
            handoff
        )
        .await?,
        RingPreparationOutcome::NoActiveQueue
    );
    PostgresQueueHoldRepository::new(fixture.pool.clone())
        .set_held(&hold, false)
        .await?;
    let resumed = claim(&fixture, "resumed").await?;
    assert_eq!(resumed.job.id, JobId::new("first")?);
    Ok(())
}
