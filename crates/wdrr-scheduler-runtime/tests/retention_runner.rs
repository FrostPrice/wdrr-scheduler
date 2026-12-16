use std::{
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};
use tokio::{sync::watch, time::timeout};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::*;

fn settings(left: bool, right: bool) -> RetentionRunSettings {
    let window = RetentionWindow::new(Duration::from_micros(1)).unwrap();
    RetentionRunSettings::new(
        left.then_some(window),
        right.then_some(window),
        RetentionLimit::new(1).unwrap(),
        Duration::from_millis(10),
        Duration::from_millis(1),
        Duration::from_millis(1),
    )
    .unwrap()
}
struct Fake {
    calls: Arc<Mutex<Vec<RetentionCommand>>>,
    stop: watch::Sender<bool>,
    timeout_first: bool,
    failure: Option<RetentionError>,
    stop_after: usize,
}
impl RetentionRepository for Fake {
    fn scrub<'a>(&'a self, command: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async move {
            let count = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(command.clone());
                calls.len()
            };
            if self.timeout_first && count == 1 {
                std::future::pending::<()>().await;
            }
            if count == self.stop_after {
                self.stop.send(true).unwrap();
            }
            if let Some(error) = self.failure {
                return Err(error);
            }
            Ok(RetentionBatch {
                examined: 1,
                scrubbed: 0,
                skipped: 1,
                removed_bytes: 0,
                next: (count < 3).then(|| RetentionCursor {
                    sweep_started_at: UNIX_EPOCH,
                    since: UNIX_EPOCH,
                    id: RetentionRecordId::new(format!("row-{count}")).unwrap(),
                }),
            })
        })
    }
}
fn runner(fake: Fake, settings: RetentionRunSettings) -> RetentionRunner<Fake> {
    RetentionRunner::new(
        fake,
        settings,
        ActorId::new("maintenance").unwrap(),
        ErrorCode::new("retention").unwrap(),
    )
}
#[tokio::test]
async fn alternates_classes_and_continues_skips_then_restarts_exhausted_sweep() {
    let (stop, mut rx) = watch::channel(false);
    let calls = Arc::new(Mutex::new(vec![]));
    let runner = runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: false,
            failure: None,
            stop_after: 5,
        },
        settings(true, true),
    );
    timeout(Duration::from_secs(1), runner.run(&mut rx))
        .await
        .unwrap()
        .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].class, RetentionClass::TerminalJobPayload);
    assert_eq!(calls[1].class, RetentionClass::PublishedOutboxBody);
    assert_eq!(calls[2].after.as_ref().unwrap().id.as_str(), "row-1");
    assert_eq!(calls[3].after.as_ref().unwrap().id.as_str(), "row-2");
    assert!(calls[4].after.is_none());
}
#[tokio::test]
async fn timeout_replays_same_cursor_and_disabled_class_is_never_called() {
    let (stop, mut rx) = watch::channel(false);
    let calls = Arc::new(Mutex::new(vec![]));
    let runner = runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: true,
            failure: None,
            stop_after: 2,
        },
        settings(false, true),
    );
    timeout(Duration::from_secs(1), runner.run(&mut rx))
        .await
        .unwrap()
        .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|c| c.class == RetentionClass::PublishedOutboxBody && c.after.is_none())
    );
}
#[tokio::test]
async fn storage_errors_retry_but_corruption_returns_and_initial_shutdown_does_no_work() {
    for (failure, should_fail) in [
        (RetentionError::Unavailable, false),
        (RetentionError::CorruptRow, true),
    ] {
        let (stop, mut rx) = watch::channel(false);
        let calls = Arc::new(Mutex::new(vec![]));
        let runner = runner(
            Fake {
                calls: calls.clone(),
                stop,
                timeout_first: false,
                failure: Some(failure),
                stop_after: 2,
            },
            settings(true, false),
        );
        let result = timeout(Duration::from_secs(1), runner.run(&mut rx))
            .await
            .unwrap();
        assert_eq!(result.is_err(), should_fail);
        assert_eq!(calls.lock().unwrap().len(), if should_fail { 1 } else { 2 });
    }
    let (stop, mut rx) = watch::channel(true);
    let calls = Arc::new(Mutex::new(vec![]));
    runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: false,
            failure: None,
            stop_after: 1,
        },
        settings(true, false),
    )
    .run(&mut rx)
    .await
    .unwrap();
    assert!(calls.lock().unwrap().is_empty());
}
#[test]
fn rejects_unbounded_or_empty_runner_configuration() {
    let limit = RetentionLimit::new(1).unwrap();
    let window = RetentionWindow::new(Duration::from_secs(1)).unwrap();
    assert!(matches!(
        RetentionRunSettings::new(
            None,
            None,
            limit,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1)
        ),
        Err(RetentionRunError::NoEnabledClass)
    ));
    for duration in [Duration::ZERO, Duration::MAX] {
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                duration,
                Duration::from_secs(1),
                Duration::from_secs(1)
            )
            .is_err()
        );
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                Duration::from_secs(1),
                duration,
                Duration::from_secs(1)
            )
            .is_err()
        );
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                Duration::from_secs(1),
                Duration::from_secs(1),
                duration
            )
            .is_err()
        );
    }
}

#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
struct StopAfterPass {
    repository: wdrr_scheduler_postgres::PostgresRetentionRepository,
    stop: watch::Sender<bool>,
    returned: Arc<Mutex<Vec<RetentionBatch>>>,
}
impl RetentionRepository for StopAfterPass {
    fn scrub<'a>(&'a self, command: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async move {
            let batch = self.repository.scrub(command).await?;
            self.returned.lock().unwrap().push(batch.clone());
            self.stop.send(true).unwrap();
            Ok(batch)
        })
    }
}
#[derive(Default)]
struct RetrySamples(std::sync::atomic::AtomicUsize);
impl wdrr_scheduler_postgres::TransactionRetryJitter for RetrySamples {
    fn next_jitter(&self) -> u64 {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        u64::MAX
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn configured_retention_retry_returns_one_committed_pass_then_stops()
-> Result<(), Box<dyn std::error::Error>> {
    use std::{num::NonZeroU16, time::SystemTime};
    use wdrr_scheduler_postgres::*;
    let f = postgres::PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity(max_pending) VALUES (10)")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES ('sample','tenant','provider',1,'provider',1,1,1,1,1,16,10,10,1,1,1)").execute(&f.pool).await?;
    let job = NewJob {
        id: JobId::new("job")?,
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
            bytes: vec![1, 2, 3],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&job)
            .await?,
        AdmissionOutcome::Accepted
    );
    let actor = ActorId::new("maintenance")?;
    let reason = ErrorCode::new("retention-policy")?;
    PostgresCancellationRepository::new(f.pool.clone())
        .cancel(
            &CancellationCommand {
                job_id: job.id.clone(),
                actor: actor.clone(),
                reason: reason.clone(),
            },
            &CancellationEvent {
                event_type: EventType::new("job.cancelled")?,
                payload_version: NonZeroU16::new(1).unwrap(),
                body: vec![9],
            },
            OutboxLimits::new(1)?,
        )
        .await?;
    sqlx::query("UPDATE scheduler_outbox SET published_at=clock_timestamp()-interval '1 hour'")
        .execute(&f.pool)
        .await?;
    sqlx::raw_sql("CREATE SEQUENCE runtime_retention_calls; CREATE FUNCTION runtime_retention_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('runtime_retention_calls') = 1 THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE='40P01'; END IF; RETURN NEW; END $$; CREATE TRIGGER runtime_retention_fault BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION runtime_retention_fault()").execute(&f.pool).await?;
    let samples = Arc::new(RetrySamples::default());
    let repository = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        TransactionRetryPolicy {
            max_attempts: NonZeroU16::new(2).unwrap(),
            backoff: RetryBackoff::new(Duration::from_millis(1), Duration::from_millis(1))?,
            jitter: samples.clone(),
        },
    );
    let (stop, mut rx) = watch::channel(false);
    let returned = Arc::new(Mutex::new(vec![]));
    let runner = RetentionRunner::new(
        StopAfterPass {
            repository,
            stop,
            returned: returned.clone(),
        },
        RetentionRunSettings::new(
            Some(RetentionWindow::new(Duration::from_micros(1))?),
            None,
            RetentionLimit::new(1)?,
            Duration::from_secs(2),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )?,
        actor,
        reason,
    );
    timeout(Duration::from_secs(5), runner.run(&mut rx)).await??;
    let batches = returned.lock().unwrap().clone();
    assert_eq!(batches.len(), 1);
    assert_eq!(
        (
            batches[0].examined,
            batches[0].scrubbed,
            batches[0].skipped,
            batches[0].removed_bytes
        ),
        (1, 1, 0, 3)
    );
    assert!(batches[0].next.is_some());
    assert_eq!(samples.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM runtime_retention_calls")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(attempts, 2);
    let state:(bool,i32,i64,i64)=sqlx::query_as("SELECT payload_bytes IS NULL,octet_length(payload_digest),(SELECT count(*) FROM scheduler_audit WHERE action='job-payload-scrubbed'),(SELECT pending_count FROM scheduler_capacity) FROM scheduler_jobs").fetch_one(&f.pool).await?;
    assert_eq!(state, (true, 32, 1, 0));
    let body: Vec<u8> = sqlx::query_scalar("SELECT body FROM scheduler_outbox")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(body, vec![9]);
    assert_eq!(
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&job)
            .await?,
        AdmissionOutcome::AlreadyPresent
    );
    Ok(())
}
