mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, AttemptStartOutcome,
    AttemptStartRepository, ClaimOutcome, ClaimRepository, ClaimedJob, CoordinatorId,
    CoordinatorRepository, EffectiveUserId, EventType, ExecutionTiming, FailureCompletionOutcome,
    FailureCompletionRepository, HandoffLimits, JobCost, JobId, JobPayload, LeaseToken,
    NamespaceId, NewJob, OutboxLimits, PartitionKey, ProviderId, ProviderLimits,
    RingPreparationOutcome, RingPreparationRepository, StartedAttempt, SuccessCompletionError,
    SuccessCompletionOutcome, SuccessCompletionRepository, SuccessEvent, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresAttemptStartRepository, PostgresClaimRepository,
    PostgresCoordinatorRepository, PostgresFailureCompletionRepository,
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
            .prepare(&partition, &owner, fence, NonZeroU16::new(3).unwrap())
            .await?
        {
            head = Some(candidate);
            break;
        }
    }
    let head = head.expect("pending head must become candidate");
    assert_eq!(head.job_id.as_str(), format!("job-{number}"));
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
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &partition,
            &owner,
            fence,
            &head,
            &WorkerId::new("worker")?,
            &LeaseToken::new(format!("lease-{number}"))?,
            timing,
            handoff,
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
    let AttemptStartOutcome::Started(second) =
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&second)
            .await?
    else {
        panic!("second attempt must start")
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
async fn completion_defers_cancellation_and_business_expiry()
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
    let completions = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_jobs SET cancellation_requested = true WHERE job_id = 'job-1'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        completions
            .complete_success(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::CancellationRequested
    );
    sqlx::query(
        "UPDATE scheduler_jobs SET cancellation_requested = false, \
         expires_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-1'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        completions
            .complete_success(&started, &event(), OutboxLimits::new(2)?)
            .await?,
        SuccessCompletionOutcome::BusinessDeadlineElapsed
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    Ok(())
}
