mod support {
    pub mod postgres;
    pub mod release;
    pub mod transaction_retry;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, CancellationCommand, CancellationError, CancellationEvent, CancellationOutcome,
    CancellationRepository, ErrorCode, EventType, JobId, OutboxLimits,
};
use wdrr_scheduler_postgres::{PostgresCancellationRepository, migrate_postgres};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 4)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 2, 2, 4, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'user', 4, 1, 1, 3, 1, true), \
         ('sample', 'tenant', 'provider', 'leased-user', 2, 1, 1, 1, 0, false)",
    )
    .execute(&fixture.pool)
    .await?;
    for sequence in 1_i64..=3 {
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
             state, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', 'user', $2, \
             $1, 1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
        ).bind(format!("job-{sequence}")).bind(sequence).execute(&fixture.pool).await?;
    }
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at, attempt_started_at, previous_attempts) \
         VALUES ('job-leased', 'sample', 'tenant', 'provider', 'leased-user', 1, 'request-leased', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token', clock_timestamp() - interval '1 minute', \
         clock_timestamp() + interval '10 minutes', clock_timestamp() + interval '1 minute', \
         clock_timestamp() - interval '1 minute', 1)",
    ).execute(&fixture.pool).await?;
    Ok(())
}

fn command(id: &str) -> CancellationCommand {
    CancellationCommand {
        job_id: JobId::new(id).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("requested").unwrap(),
    }
}

fn event() -> CancellationEvent {
    CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_advances_only_the_current_head_and_requests_leased_work_once()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    let event = event();
    let limits = OutboxLimits::new(2)?;
    let nonhead = repository.cancel(&command("job-2"), &event, limits).await?;
    assert!(matches!(nonhead, CancellationOutcome::Cancelled { .. }));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (2, Some(1)));
    let head_command = command("job-1");
    let (a, b) = tokio::join!(
        repository.cancel(&head_command, &event, limits),
        repository.cancel(&head_command, &event, limits),
    );
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::Cancelled { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::AlreadyCancelled { .. }))
            .count(),
        1
    );
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(3)));
    assert_eq!(
        repository
            .cancel(&command("job-leased"), &event, limits)
            .await?,
        CancellationOutcome::Requested
    );
    assert_eq!(
        repository
            .cancel(&command("job-leased"), &event, limits)
            .await?,
        CancellationOutcome::AlreadyRequested
    );
    let leased: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token FROM scheduler_jobs WHERE job_id = 'job-leased'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(leased, ("leased".into(), true, Some("token".into())));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (2, 1, 2));
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(outbox, 2);
    let audit: Vec<(String, String)> =
        sqlx::query_as("SELECT action, reason FROM scheduler_audit ORDER BY audit_id")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(
        audit,
        vec![
            ("job_cancelled".into(), "requested".into()),
            ("job_cancelled".into(), "requested".into()),
            ("cancellation_requested".into(), "requested".into()),
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn outbox_failure_rolls_back_unleased_cancellation() -> Result<(), Box<dyn std::error::Error>>
{
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .cancel(&command("job-1"), &event(), OutboxLimits::new(1)?)
            .await,
        Err(CancellationError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_cancel_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_cancel_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_cancel_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository
            .cancel(&command("job-1"), &event(), OutboxLimits::new(2)?)
            .await,
        Err(CancellationError::Unavailable)
    );
    let job: (String, i64) = sqlx::query_as(
        "SELECT state, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("pending".into(), 0));
    let counters: (i64, i64) = sqlx::query_as(
        "SELECT p.pending_count, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (4, 4));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unstarted_lease_cancels_immediately_and_releases_reservations_once()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count + 2")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET pending_count = pending_count + 2, \
         in_flight = in_flight + 1, unstarted = unstarted + 1",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'unstarted-user', 3, 1, 1, 2)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at) VALUES \
         ('job-unstarted', 'sample', 'tenant', 'provider', 'unstarted-user', 1, 'request-u1', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token-u1', clock_timestamp(), clock_timestamp() + interval '10 minutes', \
         clock_timestamp() + interval '1 minute'), \
         ('job-after', 'sample', 'tenant', 'provider', 'unstarted-user', 2, 'request-u2', 1, \
         'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour', \
         NULL, NULL, NULL, NULL, NULL)",
    )
    .execute(&fixture.pool)
    .await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    let command = command("job-unstarted");
    let event = event();
    assert_eq!(
        repository
            .cancel(&command, &event, OutboxLimits::new(1)?)
            .await,
        Err(CancellationError::BodyTooLarge)
    );
    let before: (String, Option<String>, i32) = sqlx::query_as(
        "SELECT j.state, j.lease_token, p.unstarted FROM scheduler_jobs j \
         CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-unstarted'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(before, ("leased".into(), Some("token-u1".into()), 1));
    let (first, second) = tokio::join!(
        repository.cancel(&command, &event, OutboxLimits::new(2)?),
        repository.cancel(&command, &event, OutboxLimits::new(2)?),
    );
    let outcomes = [first?, second?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::Cancelled { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::AlreadyCancelled { .. }))
            .count(),
        1
    );
    let job: (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT state, lease_token, lease_owner FROM scheduler_jobs WHERE job_id = 'job-unstarted'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("cancelled".into(), None, None));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'unstarted-user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (5, 1, 0, 5));
    let outbox: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-unstarted'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(outbox, 1);
    Ok(())
}

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
use wdrr_scheduler_core::{
    EffectiveUserId, JobInspectionScope, NamespaceId, PartitionKey, ProviderId,
    ScopedCancellationCommand, ScopedCancellationRepository, TenantId,
};

fn scope(id: &str, user: &str) -> JobInspectionScope {
    JobInspectionScope {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new(user).unwrap(),
        job_id: JobId::new(id).unwrap(),
    }
}

async fn retry_fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    Ok(f)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_conflicts_commit_one_request_or_terminal_receipt()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in ["pending", "retry_wait", "unstarted", "started"] {
        let f = retry_fixture().await?;
        let leased = matches!(kind, "unstarted" | "started");
        let id = if leased { "job-leased" } else { "job-1" };
        if kind == "unstarted" {
            sqlx::raw_sql("UPDATE scheduler_jobs SET attempt_started_at = NULL, previous_attempts = 0 WHERE job_id = 'job-leased'; UPDATE scheduler_partitions SET unstarted = 1").execute(&f.pool).await?;
        } else if kind == "retry_wait" {
            sqlx::query("UPDATE scheduler_jobs SET state = 'retry_wait', ready_at = clock_timestamp() + interval '1 hour' WHERE job_id = 'job-1'").execute(&f.pool).await?;
        }
        inject(&f, "audit", if leased { "40P01" } else { "40001" }, 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresCancellationRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(1)),
        );
        let scoped = ScopedCancellationCommand {
            scope: scope(id, if leased { "leased-user" } else { "user" }),
            actor: command(id).actor,
            reason: command(id).reason,
        };
        let first = repo
            .cancel_scoped(&scoped, &event(), OutboxLimits::new(2)?)
            .await?;
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        assert_eq!(calls(&f).await?, 2);
        let committed = snapshot(&f).await?;
        let repeated = repo
            .cancel(&command(id), &event(), OutboxLimits::new(2)?)
            .await?;
        if kind == "started" {
            assert_eq!(first, CancellationOutcome::Requested);
            assert_eq!(repeated, CancellationOutcome::AlreadyRequested);
        } else {
            let CancellationOutcome::Cancelled {
                delivery_id,
                transition_version,
            } = first
            else {
                panic!("expected cancellation")
            };
            assert_eq!(
                repeated,
                CancellationOutcome::AlreadyCancelled {
                    delivery_id,
                    transition_version
                }
            );
        }
        assert_eq!(snapshot(&f).await?, committed);
        let totals: (i64, i32, i32, i64, i64, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count, (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit) FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&f.pool).await?;
        assert_eq!(
            totals,
            match kind {
                "started" => (4, 1, 0, 4, 0, 1),
                "unstarted" => (3, 0, 0, 3, 1, 1),
                _ => (3, 1, 0, 3, 1, 1),
            }
        );
        let audit: (String, String) = sqlx::query_as("SELECT actor, reason FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(audit, ("operator".into(), "requested".into()));
        if kind != "started" {
            let body: Vec<u8> = sqlx::query_scalar("SELECT body FROM scheduler_outbox")
                .fetch_one(&f.pool)
                .await?;
            assert_eq!(body, event().body);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_retry_failures_and_scope_refusals_preserve_state()
-> Result<(), Box<dyn std::error::Error>> {
    for id in ["job-1", "job-leased"] {
        for (state, configured, expected_calls, expected_samples) in [
            ("40001", true, 2, 1),
            ("23505", true, 1, 0),
            ("40P01", false, 1, 0),
        ] {
            let f = retry_fixture().await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let repo = if configured {
                PostgresCancellationRepository::with_transaction_retry(
                    f.pool.clone(),
                    policy(samples.clone(), 2, Duration::from_millis(1)),
                )
            } else {
                PostgresCancellationRepository::new(f.pool.clone())
            };
            let before = snapshot(&f).await?;
            assert_eq!(
                repo.cancel(&command(id), &event(), OutboxLimits::new(2)?)
                    .await,
                Err(CancellationError::Unavailable)
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, expected_calls);
            assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
        }
    }
    let f = retry_fixture().await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresCancellationRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let before = snapshot(&f).await?;
    let wrong = ScopedCancellationCommand {
        scope: scope("job-1", "wrong-user"),
        actor: command("job-1").actor,
        reason: command("job-1").reason,
    };
    assert_eq!(
        repo.cancel_scoped(&wrong, &event(), OutboxLimits::new(2)?)
            .await?,
        CancellationOutcome::NotFound
    );
    assert_eq!(
        repo.cancel(&command("job-1"), &event(), OutboxLimits::new(1)?)
            .await,
        Err(CancellationError::BodyTooLarge)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_backoff_drop_and_competing_request_are_safe()
-> Result<(), Box<dyn std::error::Error>> {
    for (id, drop_future) in [("job-1", true), ("job-1", false), ("job-leased", false)] {
        let f = retry_fixture().await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresCancellationRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(300)),
        );
        let cmd = command(id);
        let evt = event();
        let mut future = repo.cancel(&cmd, &evt, OutboxLimits::new(2)?);
        tokio::select! { result = &mut future => panic!("unexpected {result:?}"), result = tokio::time::timeout(Duration::from_secs(5), samples.sampled.notified()) => { result?; } }
        let before = snapshot(&f).await?;
        if drop_future {
            drop(future);
            tokio::time::sleep(Duration::from_millis(350)).await;
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, 1);
        } else {
            PostgresCancellationRepository::new(f.pool.clone())
                .cancel(&cmd, &evt, OutboxLimits::new(2)?)
                .await?;
            let committed = snapshot(&f).await?;
            let result = future.await?;
            assert!(matches!(
                result,
                CancellationOutcome::AlreadyCancelled { .. }
                    | CancellationOutcome::AlreadyRequested
            ));
            assert_eq!(snapshot(&f).await?, committed);
            assert_eq!(calls(&f).await?, 2);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_retry_rechecks_a_new_attempt_marker() -> Result<(), Box<dyn std::error::Error>>
{
    let f = retry_fixture().await?;
    sqlx::raw_sql("UPDATE scheduler_jobs SET attempt_started_at = NULL, previous_attempts = 0 WHERE job_id = 'job-leased'; UPDATE scheduler_partitions SET unstarted = 1").execute(&f.pool).await?;
    inject(&f, "outbox", "40P01", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresCancellationRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(300)),
    );
    let cmd = command("job-leased");
    let evt = event();
    let mut future = repo.cancel(&cmd, &evt, OutboxLimits::new(2)?);
    tokio::select! { result = &mut future => panic!("unexpected {result:?}"), result = tokio::time::timeout(Duration::from_secs(5), samples.sampled.notified()) => { result?; } }
    // Fixture control installs the durable marker/counter changes of a competing
    // committed start. Actual start authorization is covered by attempt_start.
    sqlx::raw_sql("BEGIN; UPDATE scheduler_jobs SET attempt_started_at = clock_timestamp(), previous_attempts = 1 WHERE job_id = 'job-leased'; UPDATE scheduler_partitions SET unstarted = 0; COMMIT").execute(&f.pool).await?;
    assert_eq!(future.await?, CancellationOutcome::Requested);
    let job: (String, bool, Option<String>, i32) = sqlx::query_as("SELECT state, cancellation_requested, lease_token, previous_attempts FROM scheduler_jobs WHERE job_id = 'job-leased'").fetch_one(&f.pool).await?;
    assert_eq!(job, ("leased".into(), true, Some("token".into()), 1));
    let totals: (i64,i32,i64,i64) = sqlx::query_as("SELECT pending_count, in_flight, (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit) FROM scheduler_partitions").fetch_one(&f.pool).await?;
    assert_eq!(totals, (4, 1, 0, 1));
    assert_eq!(calls(&f).await?, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn cancellation_replays_and_errors_release_lifecycle_locks()
-> Result<(), Box<dyn std::error::Error>> {
    use support::release::{check_lifecycle_locks, gated_pool};
    let f = retry_fixture().await?;
    let limits = OutboxLimits::new(2)?;
    let repo = PostgresCancellationRepository::new(f.pool.clone());
    let CancellationOutcome::Cancelled {
        delivery_id,
        transition_version,
    } = repo.cancel(&command("job-1"), &event(), limits).await?
    else {
        panic!("expected cancellation")
    };
    assert_eq!(
        repo.cancel(&command("job-leased"), &event(), limits)
            .await?,
        CancellationOutcome::Requested
    );
    let before = snapshot(&f).await?;
    for (id, limit, expected) in [
        (
            "job-1",
            limits,
            Ok(CancellationOutcome::AlreadyCancelled {
                delivery_id,
                transition_version,
            }),
        ),
        (
            "job-leased",
            limits,
            Ok(CancellationOutcome::AlreadyRequested),
        ),
        (
            "job-2",
            OutboxLimits::new(1)?,
            Err(CancellationError::BodyTooLarge),
        ),
    ] {
        let (pool, gate) = gated_pool(&f).await?;
        let result = PostgresCancellationRepository::new(pool.clone())
            .cancel(&command(id), &event(), limit)
            .await;
        check_lifecycle_locks(&f, pool, gate, id).await?;
        assert_eq!(result, expected);
        assert_eq!(snapshot(&f).await?, before);
    }
    Ok(())
}
