mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;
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
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (pending_count, max_pending) VALUES (1, 10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, pending_count, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 2, 2, 2, 16, 10, 10, 1, 1, 2, 2)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight, next_sequence, head_sequence, pending_count, deficit, visit_funded) VALUES ('sample', 'tenant', 'provider', 'user', 1, 2, 1, 1, 1, true)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, ready_at, expires_at, previous_attempts, transition_version) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, 'retry_wait', clock_timestamp() + interval '1 hour', clock_timestamp() + interval '2 hours', 1, 1)").execute(&fixture.pool).await?;
    Ok(())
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
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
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
