mod support {
    pub mod postgres;
    pub mod scoped_job;
    pub mod transaction_retry;
}
use support::{postgres::PostgresFixture, scoped_job::seed};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn command(version: u64) -> RetryWakeCommand {
    RetryWakeCommand {
        job_id: JobId::new("job").unwrap(),
        expected_transition_version: TransitionVersion::new(version).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("provider-recovered").unwrap(),
    }
}
async fn ready(fixture: &PostgresFixture) -> Result<chrono::DateTime<chrono::Utc>, sqlx::Error> {
    sqlx::query_scalar("SELECT ready_at FROM scheduler_jobs WHERE job_id = 'job'")
        .fetch_one(&fixture.pool)
        .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn concurrent_wakes_audit_once_without_changing_the_retry_cycle()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at = clock_timestamp() + interval '1 hour'").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us, next_allowed_at) VALUES ('provider', 'sample', 'tenant', 'provider', 'user', 1, clock_timestamp() + interval '1 hour')").execute(&fixture.pool).await?;
    let slots_before: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) = sqlx::query_as("SELECT p.provider_next_slot_at, r.next_allowed_at FROM scheduler_partitions p CROSS JOIN scheduler_user_rates r").fetch_one(&fixture.pool).await?;
    let previous = ready(&fixture).await?;
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    let cmd = command(1);
    let (a, b) = tokio::join!(repo.wake_retry(&cmd), repo.wake_retry(&cmd));
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| matches!(r, RetryWakeOutcome::Woken { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| matches!(r, RetryWakeOutcome::AlreadyReady { .. }))
            .count(),
        1
    );
    let current = ready(&fixture).await?;
    assert!(current < previous);
    assert!(outcomes.contains(&RetryWakeOutcome::Woken {
        previous_ready_at: previous.into(),
        ready_at: current.into()
    }));
    let state: (String, i32, i64, bool) = sqlx::query_as("SELECT state, previous_attempts, transition_version, ready_at <= clock_timestamp() AND lease_token IS NULL FROM scheduler_jobs").fetch_one(&fixture.pool).await?;
    assert_eq!(state, ("retry_wait".into(), 1, 1, true));
    let queue: (i64, bool, i64, Option<i64>) = sqlx::query_as(
        "SELECT deficit, visit_funded, pending_count, head_sequence FROM scheduler_user_queues",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(queue, (1, true, 1, Some(1)));
    let counters: (i64, i32, i32, i64, i64) = sqlx::query_as("SELECT pending_count, in_flight, unstarted, (SELECT pending_count FROM scheduler_capacity), (SELECT count(*) FROM scheduler_outbox) FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (1, 0, 0, 1, 0));
    let slots_after: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) = sqlx::query_as("SELECT p.provider_next_slot_at, r.next_allowed_at FROM scheduler_partitions p CROSS JOIN scheduler_user_rates r").fetch_one(&fixture.pool).await?;
    assert_eq!(slots_before, slots_after);
    let audit: (String, String, String, String, chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>, i64) = sqlx::query_as("SELECT actor, reason, job_id, effective_user, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version FROM scheduler_audit WHERE action = 'retry-woken'").fetch_one(&fixture.pool).await?;
    assert_eq!(
        audit,
        (
            "operator".into(),
            "provider-recovered".into(),
            "job".into(),
            "user".into(),
            previous,
            current,
            1
        )
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_refuses_missing_stale_other_states_and_non_head_jobs()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    let original = ready(&fixture).await?;
    let mut missing = command(1);
    missing.job_id = JobId::new("missing")?;
    assert_eq!(repo.wake_retry(&missing).await?, RetryWakeOutcome::NotFound);
    assert_eq!(
        repo.wake_retry(&command(2)).await?,
        RetryWakeOutcome::StaleVersion { current: 1 }
    );
    for state in [
        "pending",
        "succeeded",
        "failed",
        "expired",
        "cancelled",
        "sidelined",
    ] {
        sqlx::query("UPDATE scheduler_jobs SET state = $1")
            .bind(state)
            .execute(&fixture.pool)
            .await?;
        assert_eq!(
            repo.wake_retry(&command(1)).await?,
            RetryWakeOutcome::NotRetryWait
        );
    }
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_token = 'token', lease_owner = 'worker', claimed_at = clock_timestamp(), lease_expires_at = clock_timestamp() + interval '1 minute', handoff_expires_at = clock_timestamp() + interval '30 seconds'").execute(&fixture.pool).await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::NotRetryWait
    );
    sqlx::query("UPDATE scheduler_jobs SET state = 'retry_wait', lease_token = NULL, lease_owner = NULL, claimed_at = NULL, lease_expires_at = NULL, handoff_expires_at = NULL, user_sequence = 2").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET next_sequence = 3")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::NotQueueHead
    );
    sqlx::raw_sql(
        "UPDATE scheduler_user_queues SET head_sequence=2, pending_count=2;
         UPDATE scheduler_partitions SET pending_count=2;
         UPDATE scheduler_capacity SET pending_count=2;
         INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user,
              user_sequence, application_reference, cost, payload_kind, payload_version,
              payload_bytes, expires_at)
         VALUES ('earlier','sample','tenant','provider','user',1,'earlier',1,'inline',1,
                 ''::bytea,clock_timestamp()+interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await,
        Err(RetryWakeError::InconsistentState)
    );
    assert_eq!(
        repo.wake_scoped_retry(&scoped(1)).await,
        Err(RetryWakeError::InconsistentState)
    );
    assert_eq!(ready(&fixture).await?, original);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_preserves_cancellation_deadline_and_already_due_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    let original = ready(&fixture).await?;
    sqlx::query("UPDATE scheduler_jobs SET cancellation_requested = true")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::CancellationRequested
    );
    sqlx::query("UPDATE scheduler_jobs SET cancellation_requested = false, expires_at = clock_timestamp() - interval '1 second'").execute(&fixture.pool).await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::BusinessDeadlineElapsed
    );
    assert_eq!(ready(&fixture).await?, original);
    sqlx::query("UPDATE scheduler_jobs SET expires_at = clock_timestamp() + interval '1 hour', ready_at = clock_timestamp() - interval '1 second'").execute(&fixture.pool).await?;
    let due = ready(&fixture).await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::AlreadyReady {
            ready_at: due.into()
        }
    );
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    // An out-of-range timestamp would make the wake audit undeliverable.
    sqlx::query("UPDATE scheduler_jobs SET ready_at = TIMESTAMPTZ '10000-01-01 00:00:00+00'")
        .execute(&fixture.pool)
        .await?;
    let invalid = ready(&fixture).await?;
    assert_eq!(
        repo.wake_scoped_retry(&scoped(1)).await,
        Err(RetryWakeError::InconsistentState)
    );
    assert_eq!(ready(&fixture).await?, invalid);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    // Readiness changes do not consume an additional lifecycle version.
    sqlx::query("UPDATE scheduler_jobs SET transition_version = 9223372036854775807, ready_at = clock_timestamp() + interval '30 minutes'").execute(&fixture.pool).await?;
    assert!(matches!(
        repo.wake_retry(&command(i64::MAX as u64)).await?,
        RetryWakeOutcome::Woken { .. }
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_rechecks_the_cycle_after_waiting_for_normal_writer_locks()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let original = ready(&fixture).await?;
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    let waking = tokio::spawn(async move { repo.wake_retry(&command(1)).await });
    sqlx::query("UPDATE scheduler_jobs SET transition_version = 2")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert_eq!(
        waking.await??,
        RetryWakeOutcome::StaleVersion { current: 2 }
    );
    assert_eq!(ready(&fixture).await?, original);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_failure_rolls_back_readiness_and_storage_errors_are_sanitized()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresRetryWakeRepository::new(fixture.pool.clone());
    let original = ready(&fixture).await?;
    fixture.reject_audit_inserts().await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await,
        Err(RetryWakeError::Unavailable)
    );
    assert_eq!(ready(&fixture).await?, original);
    sqlx::query("DROP TABLE scheduler_jobs CASCADE")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.wake_retry(&command(1)).await,
        Err(RetryWakeError::Unavailable)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn deadline_elapsing_during_audit_rolls_back_the_wake()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let original = ready(&fixture).await?;
    sqlx::raw_sql("CREATE FUNCTION delay_wake_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.action = 'retry-woken' THEN PERFORM pg_sleep(0.3); END IF; RETURN NEW; END $$; CREATE TRIGGER delay_wake_audit BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION delay_wake_audit();").execute(&fixture.pool).await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET expires_at = clock_timestamp() + interval '0.15 seconds'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        PostgresRetryWakeRepository::new(fixture.pool.clone())
            .wake_retry(&command(1))
            .await?,
        RetryWakeOutcome::BusinessDeadlineElapsed
    );
    assert_eq!(ready(&fixture).await?, original);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
fn scoped(version: u64) -> ScopedRetryWakeCommand {
    ScopedRetryWakeCommand {
        scope: JobInspectionScope {
            partition: PartitionKey::new(
                NamespaceId::new("sample").unwrap(),
                TenantId::new("tenant").unwrap(),
                ProviderId::new("provider").unwrap(),
            ),
            effective_user: EffectiveUserId::new("user").unwrap(),
            job_id: JobId::new("job").unwrap(),
        },
        expected_transition_version: TransitionVersion::new(version).unwrap(),
        actor: command(version).actor,
        reason: command(version).reason,
    }
}
async fn retry_fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    Ok(f)
}
async fn preserved(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j)-'ready_at' ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scoped_and_unscoped_wake_retry_uses_fresh_time_and_commits_one_audit_preserving_gates()
-> Result<(), Box<dyn std::error::Error>> {
    for is_scoped in [false, true] {
        let f = retry_fixture().await?;
        sqlx::raw_sql("UPDATE scheduler_partitions SET mode='paused',provider_next_slot_at=clock_timestamp()+interval '1 hour'; UPDATE scheduler_user_queues SET held=true; INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES ('provider','sample','tenant','provider','user',1,clock_timestamp()+interval '1 hour')").execute(&f.pool).await?;
        inject(&f, "audit", if is_scoped { "40P01" } else { "40001" }, 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresRetryWakeRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(500)),
        );
        let before = preserved(&f).await?;
        let previous = ready(&f).await?;
        let cmd = command(1);
        let sc = scoped(1);
        let mut future = if is_scoped {
            repo.wake_scoped_retry(&sc)
        } else {
            repo.wake_retry(&cmd)
        };
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        let during: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&f.pool)
            .await?;
        let RetryWakeOutcome::Woken {
            previous_ready_at,
            ready_at,
        } = future.await?
        else {
            panic!("expected wake")
        };
        assert_eq!(previous_ready_at, std::time::SystemTime::from(previous));
        assert!(ready_at >= during.into());
        assert_eq!(preserved(&f).await?, before);
        let audit:(String,String,i64,chrono::DateTime<chrono::Utc>,chrono::DateTime<chrono::Utc>)=sqlx::query_as("SELECT actor,reason,retry_wake_transition_version,previous_retry_ready_at,corrected_retry_ready_at FROM scheduler_audit").fetch_one(&f.pool).await?;
        assert_eq!(
            audit,
            (
                "operator".into(),
                "provider-recovered".into(),
                1,
                previous,
                ready_at.into()
            )
        );
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert_eq!(
            repo.wake_retry(&cmd).await?,
            RetryWakeOutcome::AlreadyReady { ready_at }
        );
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_retry_exhaustion_nonretryable_legacy_and_scope_version_refusals_preserve_state()
-> Result<(), Box<dyn std::error::Error>> {
    for is_scoped in [false, true] {
        for (state, configured, count, sampled) in [
            ("40001", true, 2, 1),
            ("23505", true, 1, 0),
            ("40P01", false, 1, 0),
        ] {
            let f = retry_fixture().await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let repo = if configured {
                PostgresRetryWakeRepository::with_transaction_retry(
                    f.pool.clone(),
                    policy(samples.clone(), 2, Duration::from_millis(1)),
                )
            } else {
                PostgresRetryWakeRepository::new(f.pool.clone())
            };
            let before = snapshot(&f).await?;
            let result = if is_scoped {
                repo.wake_scoped_retry(&scoped(1)).await
            } else {
                repo.wake_retry(&command(1)).await
            };
            assert_eq!(result, Err(RetryWakeError::Unavailable));
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
        }
    }
    let f = retry_fixture().await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetryWakeRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 3, Duration::from_millis(1)),
    );
    let before = snapshot(&f).await?;
    let mut wrong = scoped(999);
    wrong.scope.effective_user = EffectiveUserId::new("other")?;
    assert_eq!(
        repo.wake_scoped_retry(&wrong).await?,
        RetryWakeOutcome::NotFound
    );
    assert_eq!(
        repo.wake_retry(&command(2)).await?,
        RetryWakeOutcome::StaleVersion { current: 1 }
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}
async fn claim_after_wake(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(100),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(20),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
    let repo = PostgresRetryWakeRepository::new(f.pool.clone());
    assert!(matches!(
        repo.wake_retry(&command(1)).await?,
        RetryWakeOutcome::Woken { .. }
    ));
    let key = scoped(1).scope.partition;
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let RingPreparationOutcome::Candidate(head) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(
                &key,
                &owner,
                fence,
                std::num::NonZeroU16::new(1).unwrap(),
                ClaimTiming::new(timing, handoff).unwrap(),
            )
            .await?
    else {
        panic!("expected candidate")
    };
    assert!(matches!(
        PostgresClaimRepository::new(f.pool.clone())
            .claim(
                &key,
                &owner,
                fence,
                &head,
                &WorkerId::new("worker")?,
                &LeaseToken::new("token")?,
                ClaimTiming::new(timing, handoff).unwrap()
            )
            .await?,
        ClaimOutcome::Claimed(_)
    ));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wake_backoff_revalidates_scope_original_version_head_cancellation_deadline_and_claim()
-> Result<(), Box<dyn std::error::Error>> {
    for race in [
        "drop", "same", "version", "head", "cancel", "deadline", "scope", "claim",
    ] {
        let f = retry_fixture().await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresRetryWakeRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(700)),
        );
        let cmd = scoped(1);
        let before = snapshot(&f).await?;
        let mut future = repo.wake_scoped_retry(&cmd);
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        assert_eq!(snapshot(&f).await?, before);
        let expected = match race {
            "drop" => {
                drop(future);
                tokio::time::sleep(Duration::from_millis(750)).await;
                assert_eq!(snapshot(&f).await?, before);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            "same" => {
                let RetryWakeOutcome::Woken { ready_at, .. } =
                    PostgresRetryWakeRepository::new(f.pool.clone())
                        .wake_retry(&command(1))
                        .await?
                else {
                    panic!("expected wake")
                };
                RetryWakeOutcome::AlreadyReady { ready_at }
            }
            "cancel" => {
                PostgresCancellationRepository::new(f.pool.clone())
                    .cancel(
                        &CancellationCommand {
                            job_id: cmd.scope.job_id.clone(),
                            actor: cmd.actor.clone(),
                            reason: cmd.reason.clone(),
                        },
                        &CancellationEvent {
                            event_type: EventType::new("job.cancelled")?,
                            payload_version: std::num::NonZeroU16::new(1).unwrap(),
                            body: vec![1],
                        },
                        OutboxLimits::new(1)?,
                    )
                    .await?;
                RetryWakeOutcome::StaleVersion { current: 2 }
            }
            "claim" => {
                claim_after_wake(&f).await?;
                RetryWakeOutcome::StaleVersion { current: 2 }
            }
            // Fixture-only metadata/time edits exercise guards; supported
            // application APIs do not rewrite identity or FIFO ordinals.
            "version" => {
                sqlx::query("UPDATE scheduler_jobs SET transition_version=2")
                    .execute(&f.pool)
                    .await?;
                RetryWakeOutcome::StaleVersion { current: 2 }
            }
            "deadline" => {
                sqlx::query(
                    "UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'",
                )
                .execute(&f.pool)
                .await?;
                RetryWakeOutcome::BusinessDeadlineElapsed
            }
            "head" => {
                sqlx::raw_sql("UPDATE scheduler_jobs SET user_sequence=2; UPDATE scheduler_user_queues SET next_sequence=3").execute(&f.pool).await?;
                RetryWakeOutcome::NotQueueHead
            }
            "scope" => {
                sqlx::raw_sql("BEGIN; INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count) VALUES ('sample','tenant','provider','other',2,1,1,1); UPDATE scheduler_jobs SET effective_user='other'; UPDATE scheduler_user_queues SET pending_count=0,head_sequence=NULL,deficit=0,visit_funded=false WHERE effective_user='user'; COMMIT").execute(&f.pool).await?;
                RetryWakeOutcome::NotFound
            }
            _ => unreachable!(),
        };
        let committed = snapshot(&f).await?;
        assert_eq!(future.await?, expected);
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
