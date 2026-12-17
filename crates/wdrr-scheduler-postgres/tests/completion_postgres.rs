mod support {
    pub mod postgres;
    pub mod release;
}

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, AttemptStartBlock,
    AttemptStartOutcome, AttemptStartRepository, CancellationCommand, CancellationOutcome,
    CancellationRepository, ClaimOutcome, ClaimRepository, ClaimTiming, ClaimedJob, CoordinatorId,
    CoordinatorRepository, EffectiveUserId, ErrorCode, EventType, ExecutionTiming,
    FailureCompletionOutcome, FailureCompletionRepository, HandoffLimits, JobCost, JobId,
    JobPayload, LeaseToken, NamespaceId, NewJob, OutboxLimits, PartitionKey, ProviderId,
    ProviderLimits, RingPreparationOutcome, RingPreparationRepository, StartedAttempt,
    StartedCancellationError, StartedCancellationOutcome, StartedCancellationRepository,
    SuccessCompletionError, SuccessCompletionOutcome, SuccessCompletionRepository, SuccessEvent,
    TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresAttemptStartRepository, PostgresCancellationRepository,
    PostgresClaimRepository, PostgresCoordinatorRepository, PostgresFailureCompletionRepository,
    PostgresRingPreparationRepository, PostgresSuccessCompletionRepository, migrate_postgres,
};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for number in 1..=2 {
        let job = NewJob {
            id: JobId::new(format!("job-{number}"))?,
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(format!("request-{number}"))?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        };
        assert_eq!(admission.admit(&job).await?, AdmissionOutcome::Accepted);
    }
    Ok(())
}

async fn claim(
    fixture: &PostgresFixture,
    number: u32,
) -> Result<ClaimedJob, Box<dyn std::error::Error>> {
    claim_with_token(fixture, number, LeaseToken::new(format!("lease-{number}"))?).await
}

async fn claim_with_token(
    fixture: &PostgresFixture,
    number: u32,
    token: LeaseToken,
) -> Result<ClaimedJob, Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing,
    )?;
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let fence = coordinator
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let mut head = None;
    for _ in 0..3 {
        if let RingPreparationOutcome::Candidate(candidate) = ring
            .prepare(
                &partition,
                &owner,
                fence,
                NonZeroU16::new(3).unwrap(),
                ClaimTiming::new(timing, handoff).unwrap(),
            )
            .await?
        {
            head = Some(candidate);
            break;
        }
    }
    let head = head.expect("pending head must become candidate");
    assert_eq!(head.job_id.as_str(), format!("job-{number}"));
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &partition,
            &owner,
            fence,
            &head,
            &WorkerId::new("worker")?,
            &token,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    else {
        panic!("prepared head must be claimable")
    };
    Ok(*claim)
}

fn event() -> SuccessEvent {
    SuccessEvent {
        event_type: EventType::new("job.succeeded").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1, 2],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn started_cancellation_acknowledgement_is_fenced_atomic_and_idempotent()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    let completion = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let cancel_event = SuccessEvent {
        event_type: EventType::new("job.cancelled")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![9, 8],
    };
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        completion
            .acknowledge(&started, &cancel_event, limits)
            .await?,
        StartedCancellationOutcome::NotRequested
    );
    let command = CancellationCommand {
        job_id: claim.job.id.clone(),
        actor: ActorId::new("application")?,
        reason: ErrorCode::new("requested")?,
    };
    assert_eq!(
        PostgresCancellationRepository::new(fixture.pool.clone())
            .cancel(&command, &cancel_event, limits)
            .await?,
        CancellationOutcome::Requested
    );
    let mut forged_claim = claim.clone();
    forged_claim.lease_token = LeaseToken::new("forged")?;
    let forged = StartedAttempt::from_committed_start(forged_claim)?;
    assert_eq!(
        completion
            .acknowledge(&forged, &cancel_event, limits)
            .await?,
        StartedCancellationOutcome::StaleLease
    );
    assert_eq!(
        completion
            .acknowledge(&started, &cancel_event, OutboxLimits::new(1)?)
            .await,
        Err(StartedCancellationError::BodyTooLarge)
    );
    let (a, b) = tokio::join!(
        completion.acknowledge(&started, &cancel_event, limits),
        completion.acknowledge(&started, &cancel_event, limits),
    );
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, StartedCancellationOutcome::Cancelled { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(
                outcome,
                StartedCancellationOutcome::AlreadyCancelled { .. }
            ))
            .count(),
        1
    );
    let state: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT state, lease_token, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("cancelled".into(), None, 2));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 1));
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'worker_cancellation_acknowledged'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, 1);
    let outbox: (String, Vec<u8>) =
        sqlx::query_as("SELECT event_type, body FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(outbox, ("job.cancelled".into(), vec![9, 8]));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn confirmed_success_wins_over_a_started_cancellation_request()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    let command = CancellationCommand {
        job_id: claim.job.id.clone(),
        actor: ActorId::new("application")?,
        reason: ErrorCode::new("requested")?,
    };
    assert_eq!(
        PostgresCancellationRepository::new(fixture.pool.clone())
            .cancel(&command, &event(), OutboxLimits::new(2)?)
            .await?,
        CancellationOutcome::Requested
    );
    let completion = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    assert!(matches!(
        completion
            .complete_success(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    let state: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token FROM scheduler_jobs WHERE job_id = 'job-1'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(state, ("succeeded".into(), false, None));
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn expired_started_cancellation_lease_stays_for_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    let command = CancellationCommand {
        job_id: claim.job.id.clone(),
        actor: ActorId::new("application")?,
        reason: ErrorCode::new("requested")?,
    };
    assert_eq!(
        PostgresCancellationRepository::new(fixture.pool.clone())
            .cancel(&command, &event(), OutboxLimits::new(2)?)
            .await?,
        CancellationOutcome::Requested
    );
    sqlx::query("UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second', handoff_expires_at = clock_timestamp() - interval '2 seconds' WHERE job_id = 'job-1'")
        .execute(&fixture.pool).await?;
    assert_eq!(
        PostgresSuccessCompletionRepository::new(fixture.pool.clone())
            .acknowledge(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        StartedCancellationOutcome::StaleLease
    );
    let state: (String, bool, i32) = sqlx::query_as(
        "SELECT j.state, j.cancellation_requested, p.in_flight FROM scheduler_jobs j \
         CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("leased".into(), true, 1));
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn terminal_failure_advances_fifo_once_and_writes_outbox()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let unstarted = StartedAttempt::from_committed_start(claim.clone())?;
    let failure_event = SuccessEvent {
        event_type: EventType::new("job.failed")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![9],
    };
    let limits = OutboxLimits::new(1)?;
    assert_eq!(
        failure
            .complete_failure(&unstarted, &failure_event, limits)
            .await?,
        FailureCompletionOutcome::NotStarted
    );
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    let mut forged_claim = claim.clone();
    forged_claim.lease_token = LeaseToken::new("forged")?;
    let forged = StartedAttempt::from_committed_start(forged_claim)?;
    assert_eq!(
        failure
            .complete_failure(&forged, &failure_event, limits)
            .await?,
        FailureCompletionOutcome::StaleLease
    );
    let (left, right) = tokio::join!(
        failure.complete_failure(&started, &failure_event, limits),
        failure.complete_failure(&started, &failure_event, limits)
    );
    let outcomes = [left?, right?];
    let completed = outcomes
        .iter()
        .find_map(|outcome| match outcome {
            FailureCompletionOutcome::Completed {
                delivery_id,
                transition_version,
            } => Some((delivery_id.clone(), *transition_version)),
            _ => None,
        })
        .expect("one contender must complete");
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, FailureCompletionOutcome::AlreadyCompleted { .. }))
            .count(),
        1
    );
    assert_eq!(
        failure
            .complete_failure(&started, &failure_event, limits)
            .await?,
        FailureCompletionOutcome::AlreadyCompleted {
            delivery_id: completed.0.clone(),
            transition_version: completed.1,
        }
    );
    assert_eq!(
        PostgresSuccessCompletionRepository::new(fixture.pool.clone())
            .complete_success(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::StaleLease
    );
    let state: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT state, lease_token, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("failed".into(), None, completed.1.get() as i64));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c WHERE p.provider = 'provider'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 1));
    let outbox: (String, String, Vec<u8>) = sqlx::query_as(
        "SELECT delivery_id, event_type, body FROM scheduler_outbox WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        outbox,
        (completed.0.as_str().into(), "job.failed".into(), vec![9])
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scheduler_audit WHERE action = 'job_failed'"
        )
        .fetch_one(&fixture.pool)
        .await?,
        1
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn success_completion_is_fenced_idempotent_and_atomic_with_outbox()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let first = claim(&fixture, 1).await?;
    let fake = StartedAttempt::from_committed_start(first.clone())?;
    let completions = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        completions
            .complete_success(&fake, &event(), limits)
            .await?,
        SuccessCompletionOutcome::NotStarted
    );
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&first)
            .await?
    else {
        panic!("attempt must start")
    };
    let mut forged_claim = first.clone();
    forged_claim.lease_token = LeaseToken::new("forged")?;
    let forged = StartedAttempt::from_committed_start(forged_claim)?;
    assert_eq!(
        completions
            .complete_success(&forged, &event(), limits)
            .await?,
        SuccessCompletionOutcome::StaleLease
    );
    assert_eq!(
        completions
            .complete_success(&started, &event(), OutboxLimits::new(1)?)
            .await,
        Err(SuccessCompletionError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        completions
            .complete_success(&started, &event(), limits)
            .await,
        Err(SuccessCompletionError::Unavailable)
    );
    let after_rollback: (String, i64, i32) = sqlx::query_as(
        "SELECT j.state, p.pending_count, p.in_flight FROM scheduler_jobs j \
         JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(after_rollback, ("leased".into(), 2, 1));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    sqlx::raw_sql("DROP TRIGGER reject_outbox ON scheduler_outbox; DROP FUNCTION reject_outbox();")
        .execute(&fixture.pool)
        .await?;
    let success_event = event();
    let (left, right) = tokio::join!(
        completions.complete_success(&started, &success_event, limits),
        completions.complete_success(&started, &success_event, limits)
    );
    let outcomes = [left?, right?];
    let SuccessCompletionOutcome::Completed {
        delivery_id,
        transition_version,
    } = outcomes
        .iter()
        .find(|outcome| matches!(outcome, SuccessCompletionOutcome::Completed { .. }))
        .expect("one contender must complete")
    else {
        unreachable!()
    };
    let delivery_id = delivery_id.clone();
    let transition_version = *transition_version;
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, SuccessCompletionOutcome::AlreadyCompleted { .. }))
            .count(),
        1
    );
    assert_eq!(delivery_id.as_str().len(), 69);
    assert_eq!(
        completions
            .complete_success(&started, &event(), limits)
            .await?,
        SuccessCompletionOutcome::AlreadyCompleted {
            delivery_id: delivery_id.clone(),
            transition_version,
        }
    );
    let first_state: (String, Option<String>, i32, i64) = sqlx::query_as(
        "SELECT state, lease_token, previous_attempts, transition_version \
         FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        first_state,
        ("succeeded".into(), None, 1, transition_version.get() as i64)
    );
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c WHERE p.provider = 'provider'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 1));
    let outbox: (String, i64, String, Vec<u8>) = sqlx::query_as(
        "SELECT delivery_id, transition_version, event_type, body FROM scheduler_outbox \
         WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        outbox,
        (
            delivery_id.as_str().into(),
            transition_version.get() as i64,
            "job.succeeded".into(),
            vec![1, 2]
        )
    );

    let second = claim(&fixture, 2).await?;
    let second_outcome = PostgresAttemptStartRepository::new(fixture.pool.clone())
        .start(&second)
        .await?;
    let AttemptStartOutcome::Started(second) = second_outcome else {
        panic!("second attempt must start: {second_outcome:?}")
    };
    assert!(matches!(
        completions
            .complete_success(&second, &event(), limits)
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    let empty: (i64, Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT pending_count, head_sequence, deficit, visit_funded \
         FROM scheduler_user_queues WHERE effective_user = 'user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(empty, (0, None, 0, false));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn completion_rolls_back_if_lease_expires_during_outbox_write()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    sqlx::query(
        "UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() + interval '150 milliseconds', \
         handoff_expires_at = clock_timestamp() + interval '50 milliseconds' WHERE job_id = 'job-1'",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(
        "CREATE FUNCTION delay_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$; \
         CREATE TRIGGER delay_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION delay_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    let completions = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    assert_eq!(
        completions
            .complete_success(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::StaleLease
    );
    let state: (String, i64, i32) = sqlx::query_as(
        "SELECT j.state, p.pending_count, p.in_flight FROM scheduler_jobs j \
         JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("leased".into(), 2, 1));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn failure_completion_defers_cancellation_and_business_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let claim = claim(&fixture, 1).await?;
    let AttemptStartOutcome::Started(started) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?
    else {
        panic!("attempt must start")
    };
    let completions = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_jobs SET cancellation_requested = true WHERE job_id = 'job-1'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        completions
            .complete_failure(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        FailureCompletionOutcome::CancellationRequested
    );
    sqlx::query(
        "UPDATE scheduler_jobs SET cancellation_requested = false, \
         expires_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-1'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        completions
            .complete_failure(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        FailureCompletionOutcome::BusinessDeadlineElapsed
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    Ok(())
}

// Model a pre-repair claim that skipped job-2. The job ID, attempt and token
// remain unchanged when the operator restores job-2 as the first active row.
async fn skip_earlier_job(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET user_sequence=3 WHERE job_id='job-1';
         UPDATE scheduler_user_queues SET next_sequence=4, head_sequence=3;",
    )
    .execute(&f.pool)
    .await?;
    Ok(())
}

async fn displace_lease(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::PostgresQueueRepairRepository;
    skip_earlier_job(f).await?;
    let repair = PostgresQueueRepairRepository::new(f.pool.clone())
        .repair_queue(&QueueRepairCommand {
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("queue-drift")?,
            limit: ReconciliationLimit::new(2)?,
        })
        .await?;
    assert!(
        matches!(repair, QueueRepairOutcome::Repaired {corrected,..} if corrected.head==Some(2))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn repaired_fifo_refuses_a_late_start_but_allows_fenced_decline()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{DeclineOutcome, DeclineRepository};
    use wdrr_scheduler_postgres::PostgresDeclineRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    displace_lease(&f).await?;
    let starts = PostgresAttemptStartRepository::new(f.pool.clone());
    let mut wrong_worker = later.clone();
    wrong_worker.worker = WorkerId::new("other-worker")?;
    let mut wrong_snapshot = later.clone();
    wrong_snapshot.previous_attempts += 1;
    for stale in [wrong_worker, wrong_snapshot] {
        assert_eq!(starts.start(&stale).await?, AttemptStartOutcome::StaleLease);
    }
    assert_eq!(
        starts.start(&later).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::DisplacedHandoff)
    );
    let repo = PostgresDeclineRepository::new(f.pool.clone());
    let mut stale = later.clone();
    stale.lease_token = LeaseToken::new("stale")?;
    assert_eq!(repo.decline(&stale).await?, DeclineOutcome::StaleLease);
    assert_eq!(
        repo.decline(&later).await?,
        DeclineOutcome::Declined {
            truncated_credit: 1
        }
    );
    assert_eq!(repo.decline(&later).await?, DeclineOutcome::StaleLease);
    claim(&f, 2).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn stale_start_and_losing_decline_release_locks_before_the_next_dispatch()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{DeclineOutcome, DeclineRepository};
    use wdrr_scheduler_postgres::PostgresDeclineRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    displace_lease(&f).await?;
    let probe = "SELECT 1 FROM scheduler_partitions p
                 JOIN scheduler_user_queues q USING (namespace, tenant, provider)
                 JOIN scheduler_jobs j USING (namespace, tenant, provider, effective_user)
                 WHERE j.job_id='job-1' FOR UPDATE OF p, q, j NOWAIT";
    let mut stale = later.clone();
    stale.lease_token = LeaseToken::new("old-token")?;
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    let start = PostgresAttemptStartRepository::new(pool.clone())
        .start(&stale)
        .await;
    let after_start = sqlx::query(probe).fetch_one(&f.pool).await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(start?, AttemptStartOutcome::StaleLease);

    // Another transaction releases the valid handoff before this decline.
    assert_eq!(
        PostgresDeclineRepository::new(f.pool.clone())
            .decline(&later)
            .await?,
        DeclineOutcome::Declined {
            truncated_credit: 1
        }
    );
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    let decline = PostgresDeclineRepository::new(pool.clone())
        .decline(&later)
        .await;
    let after_decline = sqlx::query(probe).fetch_one(&f.pool).await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(decline?, DeclineOutcome::StaleLease);
    assert!(
        after_start.is_ok() && after_decline.is_ok(),
        "locks after stale start {after_start:?}, after decline {after_decline:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_takes_precedence_over_displaced_handoff_release()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{DeclineOutcome, DeclineRepository};
    use wdrr_scheduler_postgres::PostgresDeclineRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    displace_lease(&f).await?;
    // Model an outstanding cancellation request from a prior writer.
    sqlx::query("UPDATE scheduler_jobs SET cancellation_requested=true WHERE job_id='job-1'")
        .execute(&f.pool)
        .await?;
    assert_eq!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&later)
            .await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::Cancellation)
    );
    assert_eq!(
        PostgresDeclineRepository::new(f.pool.clone())
            .decline(&later)
            .await?,
        DeclineOutcome::CancellationRequested
    );
    let reserved: (i32, i32, bool) = sqlx::query_as(
        "SELECT in_flight,unstarted,handoff_displaced FROM scheduler_partitions
         CROSS JOIN scheduler_jobs WHERE job_id='job-1' AND lease_token=$1",
    )
    .bind(later.lease_token.as_str())
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(reserved, (1, 1, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancelling_the_restored_head_cannot_revive_a_displaced_refund()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::HandoffRecoveryRepository;
    use wdrr_scheduler_postgres::PostgresHandoffRecoveryRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    displace_lease(&f).await?;
    let command = CancellationCommand {
        job_id: JobId::new("job-2")?,
        actor: ActorId::new("application")?,
        reason: ErrorCode::new("requested")?,
    };
    let cancelled = PostgresCancellationRepository::new(f.pool.clone())
        .cancel(&command, &event(), OutboxLimits::new(2)?)
        .await?;
    assert!(matches!(cancelled, CancellationOutcome::Cancelled { .. }));
    sqlx::query("UPDATE scheduler_jobs SET handoff_expires_at=claimed_at WHERE job_id='job-1'")
        .execute(&f.pool)
        .await?;
    let reaper = PostgresHandoffRecoveryRepository::new(f.pool.clone());
    let batch = reaper.recover_expired(NonZeroU16::MIN).await?;
    assert_eq!(batch.recovered.len(), 1);
    assert_eq!(batch.recovered[0].job_id, later.job.id);
    assert_eq!(batch.recovered[0].truncated_credit, 1);
    assert!(
        reaper
            .recover_expired(NonZeroU16::MIN)
            .await?
            .recovered
            .is_empty()
    );
    assert_discarded_visit(&f, &later).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiring_the_restored_head_cannot_revive_displaced_start_or_credit()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        DeclineOutcome, DeclineRepository, ExpiryRepository, HeadRepairCommand, HeadRepairOutcome,
        HeadRepairRepository, ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::{
        PostgresDeclineRepository, PostgresExpiryRepository, PostgresHeadRepairRepository,
    };
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    skip_earlier_job(&f).await?;
    let repaired = PostgresHeadRepairRepository::new(f.pool.clone())
        .repair_head(&HeadRepairCommand {
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("head-drift")?,
            limit: ReconciliationLimit::new(2)?,
        })
        .await?;
    assert_eq!(
        repaired,
        HeadRepairOutcome::Repaired {
            previous: 3,
            corrected: 2
        }
    );
    sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id='job-2'")
        .execute(&f.pool).await?;
    let expired = PostgresExpiryRepository::new(f.pool.clone())
        .expire_due(NonZeroU16::MIN, &event(), OutboxLimits::new(2)?)
        .await?;
    assert_eq!(expired.expired[0].job_id.as_str(), "job-2");
    assert_eq!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&later)
            .await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::DisplacedHandoff)
    );
    assert_eq!(
        PostgresDeclineRepository::new(f.pool.clone())
            .decline(&later)
            .await?,
        DeclineOutcome::Declined {
            truncated_credit: 1
        }
    );
    assert_discarded_visit(&f, &later).await
}

async fn assert_discarded_visit(
    f: &PostgresFixture,
    old: &ClaimedJob,
) -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{DeclineOutcome, DeclineRepository};
    use wdrr_scheduler_postgres::PostgresDeclineRepository;
    let state: (i64, i64, bool, i32, i32, String) = sqlx::query_as(
        "SELECT head_sequence, deficit, visit_funded, in_flight, unstarted,
                (SELECT reason FROM scheduler_audit WHERE action='unstarted_decline')
         FROM scheduler_user_queues CROSS JOIN scheduler_partitions",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (3, 0, false, 0, 0, "truncated_credit=1".into()));
    // A new token for the very same job owns a new debit.
    let fresh = claim_with_token(f, 1, LeaseToken::new("fresh")?).await?;
    let declines = PostgresDeclineRepository::new(f.pool.clone());
    assert_eq!(declines.decline(old).await?, DeclineOutcome::StaleLease);
    assert_eq!(
        declines.decline(&fresh).await?,
        DeclineOutcome::Declined {
            truncated_credit: 0
        }
    );
    let deficit: i64 = sqlx::query_scalar("SELECT deficit FROM scheduler_user_queues")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(deficit, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repaired_fifo_preserves_the_new_head_on_worker_retry()
-> Result<(), Box<dyn std::error::Error>> {
    release_displaced_started_lease(false, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repaired_fifo_preserves_the_new_head_on_worker_success()
-> Result<(), Box<dyn std::error::Error>> {
    release_displaced_started_lease(false, true).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repaired_fifo_preserves_the_new_head_on_expired_retry()
-> Result<(), Box<dyn std::error::Error>> {
    release_displaced_started_lease(true, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repaired_fifo_preserves_the_new_head_on_exhaustion()
-> Result<(), Box<dyn std::error::Error>> {
    release_displaced_started_lease(true, true).await
}

async fn release_displaced_started_lease(
    expired: bool,
    terminal: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ExhaustedLeaseRecoveryError, ExhaustedLeaseRecoveryRepository, RetryError, RetryOutcome,
        RetryPolicy, RetryRepository, StartedLeaseRecoveryError, StartedLeaseRecoveryRepository,
    };
    use wdrr_scheduler_postgres::{
        PostgresExhaustedLeaseRecoveryRepository, PostgresRetryRepository,
        PostgresStartedLeaseRecoveryRepository,
    };
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let later = claim(&f, 1).await?;
    let AttemptStartOutcome::Started(started) = PostgresAttemptStartRepository::new(f.pool.clone())
        .start(&later)
        .await?
    else {
        panic!("attempt must start")
    };
    displace_lease(&f).await?;
    let policy = RetryPolicy::new(if terminal { 1 } else { 2 })?;
    let delay = Duration::from_secs(10);
    let limits = OutboxLimits::new(2)?;
    if expired {
        sqlx::query("UPDATE scheduler_jobs SET lease_expires_at=clock_timestamp(), handoff_expires_at=claimed_at WHERE job_id='job-1'")
            .execute(&f.pool).await?;
    }

    // Every path that refuses an inconsistent lease must free the locks
    // before the caller can run a bounded repair or another dispatch.
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=1")
        .execute(&f.pool)
        .await?;
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    match (expired, terminal) {
        (true, true) => assert_eq!(
            PostgresExhaustedLeaseRecoveryRepository::new(pool.clone())
                .fail_exhausted(NonZeroU16::MIN, policy, &event(), limits)
                .await
                .unwrap_err(),
            ExhaustedLeaseRecoveryError::InconsistentState
        ),
        (true, false) => assert_eq!(
            PostgresStartedLeaseRecoveryRepository::new(pool.clone())
                .recover_expired(NonZeroU16::MIN, policy, delay)
                .await
                .unwrap_err(),
            StartedLeaseRecoveryError::InconsistentState
        ),
        (false, true) => assert_eq!(
            PostgresSuccessCompletionRepository::new(pool.clone())
                .complete_success(&started, &event(), limits)
                .await
                .unwrap_err(),
            SuccessCompletionError::InconsistentState
        ),
        (false, false) => assert_eq!(
            PostgresRetryRepository::new(pool.clone())
                .schedule_retry(&started, policy, delay)
                .await
                .unwrap_err(),
            RetryError::InconsistentState
        ),
    }
    let locks = sqlx::query(
        "SELECT 1 FROM scheduler_capacity c CROSS JOIN scheduler_partitions p
         CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs j
         WHERE j.job_id='job-1' FOR UPDATE OF c, p, q, j NOWAIT",
    )
    .fetch_one(&f.pool)
    .await;
    // Recovery also used a connection for candidate discovery.
    cleanup.add_permits(2);
    pool.close().await;
    locks?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2")
        .execute(&f.pool)
        .await?;
    if expired {
        if terminal {
            let repo = PostgresExhaustedLeaseRecoveryRepository::new(f.pool.clone());
            assert_eq!(
                repo.fail_exhausted(NonZeroU16::MIN, policy, &event(), limits)
                    .await?
                    .failed
                    .len(),
                1
            );
        } else {
            let repo = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone());
            assert_eq!(
                repo.recover_expired(NonZeroU16::MIN, policy, delay)
                    .await?
                    .retried
                    .len(),
                1
            );
        }
    } else if terminal {
        let repo = PostgresSuccessCompletionRepository::new(f.pool.clone());
        assert!(matches!(
            repo.complete_success(&started, &event(), limits).await?,
            SuccessCompletionOutcome::Completed { .. }
        ));
    } else {
        let repo = PostgresRetryRepository::new(f.pool.clone());
        assert_eq!(
            repo.schedule_retry(&started, policy, delay).await?,
            RetryOutcome::Scheduled
        );
    }
    let state: (i64, i64, i64, i64, i32, i32, i64, String) = sqlx::query_as(
        "SELECT head_sequence,q.pending_count,p.pending_count,c.pending_count,in_flight,unstarted,
         (SELECT count(*) FROM scheduler_outbox WHERE job_id='job-1'), state
         FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_capacity c
         CROSS JOIN scheduler_jobs WHERE job_id='job-1' AND lease_token IS NULL",
    ).fetch_one(&f.pool).await?;
    let pending = if terminal { 1 } else { 2 };
    let expected = if !terminal {
        "retry_wait"
    } else if expired {
        "failed"
    } else {
        "succeeded"
    };
    assert_eq!(
        state,
        (
            2,
            pending,
            pending,
            pending,
            0,
            0,
            i64::from(terminal),
            expected.into()
        )
    );
    claim(&f, 2).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn displaced_third_lease_requires_repair_before_completion()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::PostgresQueueRepairRepository;

    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let start = PostgresAttemptStartRepository::new(f.pool.clone());
    let AttemptStartOutcome::Started(later) = start.start(&claim(&f, 1).await?).await? else {
        panic!("attempt must start")
    };
    insert_missing_predecessor(&f).await?;
    let complete = PostgresSuccessCompletionRepository::new(f.pool.clone());
    let limits = OutboxLimits::new(2)?;
    let upgrade = migrate_postgres(&f.pool).await;
    let release = complete.complete_success(&later, &event(), limits).await;
    assert!(
        upgrade.is_err() && release.is_err(),
        "upgrade {upgrade:?}, release {release:?}"
    );
    assert!(upgrade.unwrap_err().to_string().contains("leased FIFO"));
    assert_eq!(release, Err(SuccessCompletionError::InconsistentState));
    let state: (i64,i64,i64,i64,i32,String,i64) = sqlx::query_as(
        "SELECT head_sequence,q.pending_count,p.pending_count,c.pending_count,in_flight,lease_token,
             (SELECT count(*) FROM scheduler_outbox)
         FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_capacity c
         CROSS JOIN scheduler_jobs WHERE user_sequence=3",
    ).fetch_one(&f.pool).await?;
    assert_eq!(state, (1, 2, 3, 3, 1, "lease-1".into(), 0));

    let repair = PostgresQueueRepairRepository::new(f.pool.clone())
        .repair_queue(&QueueRepairCommand {
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("queue-drift")?,
            limit: ReconciliationLimit::new(3)?,
        })
        .await?;
    assert!(
        matches!(repair, QueueRepairOutcome::Repaired { corrected, .. }
        if corrected.pending == 3 && corrected.head == Some(1))
    );
    migrate_postgres(&f.pool).await?;
    assert!(matches!(
        complete.complete_success(&later, &event(), limits).await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    for number in [0, 2] {
        let AttemptStartOutcome::Started(head) = start.start(&claim(&f, number).await?).await?
        else {
            panic!("remaining head must start")
        };
        assert!(matches!(
            complete.complete_success(&head, &event(), limits).await?,
            SuccessCompletionOutcome::Completed { .. }
        ));
    }
    let state: (Option<i64>,i64,i64,i64,i32,i64) = sqlx::query_as(
        "SELECT head_sequence,q.pending_count,p.pending_count,c.pending_count,in_flight,
             (SELECT count(*) FROM scheduler_outbox)
         FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_capacity c",
    ).fetch_one(&f.pool).await?;
    assert_eq!(state, (None, 0, 0, 0, 0, 3));
    Ok(())
}

async fn insert_missing_predecessor(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    displace_lease(f).await?;
    // The active prefix is 1,2 and the lease is 3. The stored head is
    // correct but this FIFO still reports only two active jobs.
    sqlx::raw_sql(
        "INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,
             application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at)
         VALUES ('job-0','sample','tenant','provider','user',1,'request-0',1,'inline',1,''::bytea,
                 now()+interval '1 hour');
         UPDATE scheduler_user_queues SET head_sequence=1;
         UPDATE scheduler_partitions SET pending_count=3;
         UPDATE scheduler_capacity SET pending_count=3;",
    )
    .execute(&f.pool)
    .await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn displaced_third_handoff_requires_repair_before_cancellation()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        CancellationError, QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository,
        ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::PostgresQueueRepairRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let handoff = claim(&f, 1).await?;
    insert_missing_predecessor(&f).await?;
    let cancel = PostgresCancellationRepository::new(f.pool.clone());
    let command = CancellationCommand {
        job_id: handoff.job.id.clone(),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("requested")?,
    };
    let limits = OutboxLimits::new(2)?;
    // The two pending predecessors are already in the sample. Neither may
    // leave a count of one while the other and the displaced lease remain.
    for id in ["job-0", "job-2", "job-1"] {
        let target = CancellationCommand {
            job_id: JobId::new(id)?,
            actor: command.actor.clone(),
            reason: command.reason.clone(),
        };
        assert_eq!(
            cancel.cancel(&target, &event(), limits).await,
            Err(CancellationError::InconsistentState),
            "{id}"
        );
    }
    use wdrr_scheduler_core::{ExpiryError, ExpiryRepository};
    use wdrr_scheduler_postgres::PostgresExpiryRepository;
    sqlx::query(
        "UPDATE scheduler_jobs SET expires_at=now()-interval '1 second' WHERE job_id='job-0'",
    )
    .execute(&f.pool)
    .await?;
    let expiry = PostgresExpiryRepository::new(f.pool.clone());
    assert!(matches!(
        expiry.expire_due(NonZeroU16::MIN, &event(), limits).await,
        Err(ExpiryError::InconsistentState)
    ));
    sqlx::query(
        "UPDATE scheduler_jobs SET expires_at=now()+interval '1 hour' WHERE job_id='job-0'",
    )
    .execute(&f.pool)
    .await?;
    let state = async || {
        sqlx::query_as::<_, (i64, i64, i64, i64, i32, i32, Option<String>, bool, i64, i64)>(
            "SELECT head_sequence, q.pending_count, p.pending_count, c.pending_count,
                    in_flight, unstarted, lease_token, handoff_displaced,
                    (SELECT count(*) FROM scheduler_outbox),
                    (SELECT count(*) FROM scheduler_audit WHERE action='job_cancelled')
             FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p
             CROSS JOIN scheduler_capacity c CROSS JOIN scheduler_jobs WHERE user_sequence=3",
        )
        .fetch_one(&f.pool)
        .await
    };
    assert_eq!(
        state().await?,
        (1, 2, 3, 3, 1, 1, Some("lease-1".into()), true, 0, 0)
    );
    let repair = PostgresQueueRepairRepository::new(f.pool.clone())
        .repair_queue(&QueueRepairCommand {
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            actor: command.actor.clone(),
            reason: ErrorCode::new("queue-drift")?,
            limit: ReconciliationLimit::new(3)?,
        })
        .await?;
    assert!(
        matches!(repair, QueueRepairOutcome::Repaired { corrected, .. }
            if corrected.pending == 3 && corrected.head == Some(1))
    );
    assert!(matches!(
        cancel.cancel(&command, &event(), limits).await?,
        CancellationOutcome::Cancelled { .. }
    ));
    assert!(matches!(
        cancel.cancel(&command, &event(), limits).await?,
        CancellationOutcome::AlreadyCancelled { .. }
    ));
    assert_eq!(state().await?, (1, 2, 2, 2, 0, 0, None, false, 1, 1));
    claim(&f, 0).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn only_the_completing_attempt_can_replay_its_success_receipt()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{RetryPolicy, StartedLeaseRecoveryRepository};
    use wdrr_scheduler_postgres::PostgresStartedLeaseRecoveryRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let start = PostgresAttemptStartRepository::new(f.pool.clone());
    let AttemptStartOutcome::Started(first) = start.start(&claim(&f, 1).await?).await? else {
        panic!("first attempt must start")
    };
    sqlx::query("UPDATE scheduler_jobs SET lease_expires_at=clock_timestamp(), handoff_expires_at=claimed_at WHERE job_id='job-1'")
        .execute(&f.pool).await?;
    let recovered = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
        .recover_expired(
            NonZeroU16::MIN,
            RetryPolicy::new(2)?,
            Duration::from_micros(1),
        )
        .await?;
    assert_eq!(recovered.retried, vec![first.claim().job.id.clone()]);
    let next = claim_with_token(&f, 1, LeaseToken::new("second")?).await?;
    let AttemptStartOutcome::Started(second) = start.start(&next).await? else {
        panic!("recovered attempt must start")
    };
    assert_eq!(second.attempt_number().get(), 2);
    let complete = PostgresSuccessCompletionRepository::new(f.pool.clone());
    let limits = OutboxLimits::new(2)?;
    let SuccessCompletionOutcome::Completed {
        delivery_id,
        transition_version,
    } = complete.complete_success(&second, &event(), limits).await?
    else {
        panic!("second attempt must complete")
    };
    assert_eq!(
        complete.complete_success(&first, &event(), limits).await?,
        SuccessCompletionOutcome::StaleLease
    );
    assert_eq!(
        complete.complete_success(&second, &event(), limits).await?,
        SuccessCompletionOutcome::AlreadyCompleted {
            delivery_id,
            transition_version
        }
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&f.pool)
            .await?,
        1
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn completion_rejects_an_impossible_fifo_before_releasing_the_lease()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let start = PostgresAttemptStartRepository::new(f.pool.clone());
    let AttemptStartOutcome::Started(attempt) = start.start(&claim(&f, 1).await?).await? else {
        panic!("expected a started lease")
    };
    let repo = PostgresSuccessCompletionRepository::new(f.pool.clone());
    for drift in [
        "UPDATE scheduler_jobs SET user_sequence=3 WHERE job_id='job-2'",
        "UPDATE scheduler_jobs SET user_sequence=2 WHERE job_id='job-2';
         UPDATE scheduler_user_queues SET pending_count=3",
    ] {
        sqlx::raw_sql(drift).execute(&f.pool).await?;
        assert_eq!(
            repo.complete_success(&attempt, &event(), OutboxLimits::new(2)?)
                .await,
            Err(SuccessCompletionError::InconsistentState)
        );
        let state: (String, i32, i64) = sqlx::query_as(
            "SELECT j.state, p.in_flight, (SELECT count(*) FROM scheduler_outbox)
             FROM scheduler_jobs j CROSS JOIN scheduler_partitions p WHERE job_id='job-1'",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(state, ("leased".into(), 1, 0));
    }
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2")
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        repo.complete_success(&attempt, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    Ok(())
}
