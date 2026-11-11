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

fn pause(paused: bool) -> PartitionPauseCommand {
    PartitionPauseCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("maintenance").unwrap(),
        paused,
    }
}
fn job(id: &str) -> NewJob {
    NewJob {
        id: JobId::new(id).unwrap(),
        partition: pause(true).partition,
        effective_user: EffectiveUserId::new("user").unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request").unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![],
        },
        expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(4_102_444_800),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 4, 4, 4, 16, 10, 10, 1, 2, 2)").execute(&fixture.pool).await?;
    PostgresAdmissionRepository::new(fixture.pool.clone())
        .admit(&job("job"))
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pause_is_audited_idempotent_and_gates_admission_and_dispatch()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let controls = PostgresPartitionPauseRepository::new(fixture.pool.clone());
    let cmd = pause(true);
    let (a, b) = tokio::join!(controls.set_paused(&cmd), controls.set_paused(&cmd));
    let outcomes = [a?, b?];
    assert!(outcomes.contains(&PartitionPauseOutcome::Changed));
    assert!(outcomes.contains(&PartitionPauseOutcome::AlreadyInRequestedState));
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    assert!(matches!(
        admission.admit(&job("new-job")).await,
        Err(AdmissionError::Rejected { .. })
    ));
    assert_eq!(
        admission.admit(&job("job")).await?,
        AdmissionOutcome::AlreadyPresent
    );
    let owner = CoordinatorId::new("coordinator")?;
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let fence = coordinator
        .acquire(&cmd.partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    assert_eq!(
        ring.prepare(&cmd.partition, &owner, fence, NonZeroU16::new(1).unwrap())
            .await?,
        RingPreparationOutcome::PartitionUnavailable
    );
    let claim = ClaimedJob {
        job: job("job"),
        worker: WorkerId::new("worker")?,
        lease_token: LeaseToken::new("token")?,
        lease_expires_at: SystemTime::now() + Duration::from_secs(60),
        handoff_expires_at: SystemTime::now() + Duration::from_secs(30),
        previous_attempts: 0,
    };
    assert_eq!(
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::PartitionMode)
    );
    assert_eq!(
        controls.set_paused(&pause(false)).await?,
        PartitionPauseOutcome::Changed
    );
    assert!(matches!(
        ring.prepare(&cmd.partition, &owner, fence, NonZeroU16::new(1).unwrap())
            .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    assert_eq!(
        admission.admit(&job("new-job")).await?,
        AdmissionOutcome::Accepted
    );
    let audits: Vec<(String, String, String, String)> = sqlx::query_as("SELECT actor, reason, previous_partition_mode, corrected_partition_mode FROM scheduler_audit WHERE action = 'partition-pause-changed' ORDER BY audit_id").fetch_all(&fixture.pool).await?;
    assert_eq!(
        audits,
        [
            (
                "operator".into(),
                "maintenance".into(),
                "active".into(),
                "paused".into()
            ),
            (
                "operator".into(),
                "maintenance".into(),
                "paused".into(),
                "active".into()
            )
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pause_refuses_draining_missing_and_rolls_back_failed_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let controls = PostgresPartitionPauseRepository::new(fixture.pool.clone());
    let mut missing = pause(true);
    missing.partition.provider = ProviderId::new("missing")?;
    assert_eq!(
        controls.set_paused(&missing).await?,
        PartitionPauseOutcome::NotFound
    );
    sqlx::query("UPDATE scheduler_partitions SET mode = 'draining'")
        .execute(&fixture.pool)
        .await?;
    for paused in [true, false] {
        assert_eq!(
            controls.set_paused(&pause(paused)).await?,
            PartitionPauseOutcome::Draining
        );
    }
    sqlx::query("UPDATE scheduler_partitions SET mode = 'active'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        controls.set_paused(&pause(true)).await,
        Err(PolicyControlError::Unavailable)
    );
    let mode: String = sqlx::query_scalar("SELECT mode FROM scheduler_partitions")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(mode, "active");
    let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(pending, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pause_preserves_unstarted_lease_and_started_worker_can_finish()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let cmd = pause(true);
    let controls = PostgresPartitionPauseRepository::new(fixture.pool.clone());
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&cmd.partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let candidate = match PostgresRingPreparationRepository::new(fixture.pool.clone())
        .prepare(&cmd.partition, &owner, fence, NonZeroU16::new(1).unwrap())
        .await?
    {
        RingPreparationOutcome::Candidate(candidate) => candidate,
        other => panic!("unexpected preparation: {other:?}"),
    };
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
    let claim = match PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &cmd.partition,
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new("token")?,
            timing,
            handoff,
        )
        .await?
    {
        ClaimOutcome::Claimed(claim) => claim,
        other => panic!("unexpected claim: {other:?}"),
    };
    controls.set_paused(&cmd).await?;
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    assert_eq!(
        start.start(&claim).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::PartitionMode)
    );
    let stored: (String, Option<String>, i32, i32) = sqlx::query_as("SELECT j.state, j.lease_token, p.in_flight, p.unstarted FROM scheduler_jobs j JOIN scheduler_partitions p USING (namespace, tenant, provider)").fetch_one(&fixture.pool).await?;
    assert_eq!(stored, ("leased".into(), Some("token".into()), 1, 1));
    controls.set_paused(&pause(false)).await?;
    let attempt = match start.start(&claim).await? {
        AttemptStartOutcome::Started(attempt) => attempt,
        other => panic!("unexpected start: {other:?}"),
    };
    controls.set_paused(&cmd).await?;
    let event = SuccessEvent {
        event_type: EventType::new("job.succeeded")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert!(matches!(
        PostgresTerminalCompletionRepository::new(fixture.pool.clone())
            .complete_success(&attempt, &event, OutboxLimits::new(16)?)
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    let counters: (i64, i32, i32) =
        sqlx::query_as("SELECT pending_count, in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(counters, (0, 0, 0));
    Ok(())
}

fn weight_command(value: u32) -> QueueWeightCommand {
    let cmd = pause(true);
    QueueWeightCommand {
        partition: cmd.partition,
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: cmd.actor,
        reason: cmd.reason,
        weight: Weight::new(value).unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn weight_changes_preserve_funded_credit_and_only_new_visits_earn_new_quantum()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresQueueWeightRepository::new(fixture.pool.clone());
    let cmd = weight_command(3);
    let (a, b) = tokio::join!(repository.set_weight(&cmd), repository.set_weight(&cmd));
    let outcomes = [a?, b?];
    assert!(outcomes.contains(&QueueWeightOutcome::Changed {
        previous: Weight::new(1)?,
        current: Weight::new(3)?
    }));
    assert!(outcomes.contains(&QueueWeightOutcome::AlreadyInRequestedState));
    let credit: (i64, bool) =
        sqlx::query_as("SELECT deficit, visit_funded FROM scheduler_user_queues")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(credit, (0, false));
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&cmd.partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    assert!(matches!(
        ring.prepare(&cmd.partition, &owner, fence, NonZeroU16::new(1).unwrap())
            .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    repository.set_weight(&weight_command(1)).await?;
    assert!(matches!(
        ring.prepare(&cmd.partition, &owner, fence, NonZeroU16::new(1).unwrap())
            .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    let queue: (i32, i64, bool, i64, Option<i64>, bool) = sqlx::query_as("SELECT weight, deficit, visit_funded, pending_count, head_sequence, held FROM scheduler_user_queues").fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, 3, true, 1, Some(1), false));
    let audits: Vec<(i64, i64, String, String, String)> = sqlx::query_as("SELECT previous_queue_weight, corrected_queue_weight, effective_user, actor, reason FROM scheduler_audit WHERE action = 'queue-weight-changed' ORDER BY audit_id").fetch_all(&fixture.pool).await?;
    assert_eq!(
        audits,
        [
            (1, 3, "user".into(), "operator".into(), "maintenance".into()),
            (3, 1, "user".into(), "operator".into(), "maintenance".into())
        ]
    );
    let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), pending_count FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (1, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn weight_refuses_missing_and_over_limit_and_audit_failure_rolls_back()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresQueueWeightRepository::new(fixture.pool.clone());
    for value in [5, u32::MAX] {
        assert_eq!(
            repository.set_weight(&weight_command(value)).await?,
            QueueWeightOutcome::ExceedsMaximum {
                maximum: Weight::new(4)?
            }
        );
    }
    let mut missing = weight_command(2);
    missing.effective_user = EffectiveUserId::new("missing")?;
    assert_eq!(
        repository.set_weight(&missing).await?,
        QueueWeightOutcome::NotFound
    );
    missing.partition.provider = ProviderId::new("missing")?;
    assert_eq!(
        repository.set_weight(&missing).await?,
        QueueWeightOutcome::NotFound
    );
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository.set_weight(&weight_command(2)).await,
        Err(PolicyControlError::Unavailable)
    );
    let weight: i32 = sqlx::query_scalar("SELECT weight FROM scheduler_user_queues")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(weight, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn weight_rechecks_policy_after_waiting_for_normal_writer_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    let repository = PostgresQueueWeightRepository::new(fixture.pool.clone());
    let updating = tokio::spawn(async move { repository.set_weight(&weight_command(3)).await });
    sqlx::query("UPDATE scheduler_partitions SET max_weight = 1")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert_eq!(
        updating.await??,
        QueueWeightOutcome::ExceedsMaximum {
            maximum: Weight::new(1)?
        }
    );
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'queue-weight-changed'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audits, 0);
    Ok(())
}
