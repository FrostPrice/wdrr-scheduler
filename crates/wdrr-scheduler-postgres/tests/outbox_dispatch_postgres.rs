mod support {
    pub mod postgres;
}

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::PgPool;
use support::postgres::PostgresFixture;
use tokio::sync::Notify;
use wdrr_scheduler_core::{
    ErrorCode, OutboxEnvelope, OutboxPublisher, PublishError, PublishFuture,
};
use wdrr_scheduler_postgres::{
    OutboxDispatchError, OutboxDispatchOutcome, PostgresOutboxDispatcher, migrate_postgres,
};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 2, 2, 1, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'user', 2, 1, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, \
         payload_bytes, expires_at) VALUES ('job', 'sample', 'tenant', 'provider', 'user', \
         1, 'request', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, \
         event_type, payload_version, body) VALUES ('delivery', 'job', 1, 'job.succeeded', 1, $1)",
    )
    .bind(vec![1_u8, 2, 3])
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

struct ProbePublisher {
    pool: PgPool,
    fail_once: AtomicUsize,
    seen: AtomicUsize,
}

impl OutboxPublisher for ProbePublisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.delivery_id.as_str(), "delivery");
            assert_eq!(envelope.body, [1, 2, 3]);
            // NOWAIT proves dispatch released its claim transaction before
            // calling the external publisher.
            let mut tx = self.pool.begin().await.unwrap();
            sqlx::query("SELECT delivery_id FROM scheduler_outbox WHERE delivery_id = 'delivery' FOR UPDATE NOWAIT")
                .execute(&mut *tx).await.unwrap();
            tx.rollback().await.unwrap();
            self.seen.fetch_add(1, Ordering::SeqCst);
            if self.fail_once.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(PublishError::new(
                    ErrorCode::new("synthetic-failure").unwrap(),
                ))
            } else {
                Ok(())
            }
        })
    }
}

struct AcceptSecondPublisher;

impl OutboxPublisher for AcceptSecondPublisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.delivery_id.as_str(), "delivery-2");
            Ok(())
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn failed_delivery_retries_after_claim_expiry_with_the_same_id()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let dispatcher = PostgresOutboxDispatcher::new(fixture.pool.clone());
    let publisher = ProbePublisher {
        pool: fixture.pool.clone(),
        fail_once: AtomicUsize::new(0),
        seen: AtomicUsize::new(0),
    };
    assert_eq!(
        dispatcher.dispatch_one(&publisher, Duration::ZERO).await,
        Err(OutboxDispatchError::InvalidLease)
    );
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_nanos(1))
            .await,
        Err(OutboxDispatchError::InvalidLease)
    );
    assert!(matches!(
        dispatcher.dispatch_one(&publisher, Duration::from_secs(3600)).await?,
        OutboxDispatchOutcome::PublishFailed { delivery_id, code }
            if delivery_id.as_str() == "delivery" && code.as_str() == "synthetic-failure"
    ));
    let after_failure: (i64, Option<chrono::DateTime<chrono::Utc>>, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT claim_generation, claim_expires_at, published_at FROM scheduler_outbox WHERE delivery_id = 'delivery'")
            .fetch_one(&fixture.pool).await?;
    assert_eq!(after_failure.0, 1);
    assert!(after_failure.1.is_some());
    assert_eq!(after_failure.2, None);
    sqlx::query(
        "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, \
         event_type, payload_version, body) VALUES ('delivery-2', 'job', 2, 'job.progress', 1, $1)",
    )
    .bind(vec![4_u8])
    .execute(&fixture.pool)
    .await?;
    assert!(matches!(
        dispatcher.dispatch_one(&AcceptSecondPublisher, Duration::from_secs(5)).await?,
        OutboxDispatchOutcome::Published { delivery_id } if delivery_id.as_str() == "delivery-2"
    ));
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(5))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    // Exercise the database-time expiry boundary without depending on how
    // quickly the intervening database calls complete under concurrent load.
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at = clock_timestamp() - interval '1 second' WHERE delivery_id = 'delivery'")
        .execute(&fixture.pool).await?;
    assert!(matches!(
        dispatcher.dispatch_one(&publisher, Duration::from_secs(5)).await?,
        OutboxDispatchOutcome::Published { delivery_id } if delivery_id.as_str() == "delivery"
    ));
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 2);
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(5))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    let after_success: (i64, Option<chrono::DateTime<chrono::Utc>>, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT claim_generation, claim_expires_at, published_at FROM scheduler_outbox WHERE delivery_id = 'delivery'")
            .fetch_one(&fixture.pool).await?;
    assert_eq!(after_success.0, 2);
    assert_eq!(after_success.1, None);
    assert!(after_success.2.is_some());
    Ok(())
}

const DISPATCH_WAIT: Duration = Duration::from_secs(10);
type DispatchTask = tokio::task::JoinHandle<Result<OutboxDispatchOutcome, OutboxDispatchError>>;

#[derive(Default)]
struct SlowPublisher {
    entered: Notify,
    release: Notify,
    calls: AtomicUsize,
}

async fn start_slow_dispatch(
    dispatcher: PostgresOutboxDispatcher,
    lease: Duration,
) -> Result<(Arc<SlowPublisher>, DispatchTask), Box<dyn std::error::Error>> {
    let publisher = Arc::new(SlowPublisher::default());
    let slow = publisher.clone();
    let task = tokio::spawn(async move { dispatcher.dispatch_one(slow.as_ref(), lease).await });
    let task = wait_for_publisher(&publisher.entered, task, DISPATCH_WAIT).await?;
    Ok((publisher, task))
}

async fn wait_for_publisher(
    entered: &Notify,
    mut task: DispatchTask,
    limit: Duration,
) -> Result<DispatchTask, Box<dyn std::error::Error>> {
    tokio::select! {
        _ = entered.notified() => Ok(task),
        result = &mut task => Err(format!("dispatch ended before publisher entry: {result:?}").into()),
        _ = tokio::time::sleep(limit) => {
            task.abort();
            Err("timed out waiting for publisher entry".into())
        }
    }
}

#[tokio::test]
async fn publisher_entry_reports_early_completion_and_aborts_stalled_dispatch() {
    let entered = Notify::new();
    for outcome in [
        Ok(OutboxDispatchOutcome::Idle),
        Err(OutboxDispatchError::Unavailable),
    ] {
        let expected = format!("{outcome:?}");
        let task = tokio::spawn(async move { outcome });
        let error = wait_for_publisher(&entered, task, DISPATCH_WAIT)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(&expected), "{error}");
    }
    let (guard, dropped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let _guard = guard;
        std::future::pending().await
    });
    let error = wait_for_publisher(&entered, task, Duration::from_millis(1))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("timed out"));
    assert!(
        tokio::time::timeout(DISPATCH_WAIT, dropped)
            .await
            .unwrap()
            .is_err()
    );
}

impl OutboxPublisher for SlowPublisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.delivery_id.as_str(), "delivery");
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn expired_claim_cannot_ack_after_another_replica_takes_over()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let dispatcher = PostgresOutboxDispatcher::new(fixture.pool.clone());
    let (publisher, task) =
        start_slow_dispatch(dispatcher.clone(), Duration::from_secs(3600)).await?;
    assert_eq!(
        dispatcher
            .dispatch_one(publisher.as_ref(), Duration::from_secs(5))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    // Exercise the database-time expiry boundary without depending on how
    // quickly the intervening database calls complete under concurrent load.
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at = clock_timestamp() - interval '1 second' WHERE delivery_id = 'delivery'")
        .execute(&fixture.pool).await?;
    assert!(matches!(
        dispatcher.dispatch_one(publisher.as_ref(), Duration::from_secs(5)).await?,
        OutboxDispatchOutcome::Published { delivery_id } if delivery_id.as_str() == "delivery"
    ));
    publisher.release.notify_one();
    assert!(matches!(
        tokio::time::timeout(DISPATCH_WAIT, task).await???,
        OutboxDispatchOutcome::LeaseLost { delivery_id } if delivery_id.as_str() == "delivery"
    ));
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 2);
    let generation: i64 = sqlx::query_scalar(
        "SELECT claim_generation FROM scheduler_outbox WHERE delivery_id = 'delivery'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(generation, 2);
    Ok(())
}

#[derive(Default)]
struct RetrySamples {
    calls: AtomicUsize,
    sampled: Notify,
}
impl wdrr_scheduler_postgres::TransactionRetryJitter for RetrySamples {
    fn next_jitter(&self) -> u64 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.sampled.notify_one();
        u64::MAX
    }
}
fn retry_policy(
    samples: Arc<RetrySamples>,
    attempts: u16,
    delay: Duration,
) -> wdrr_scheduler_postgres::TransactionRetryPolicy {
    wdrr_scheduler_postgres::TransactionRetryPolicy {
        max_attempts: std::num::NonZeroU16::new(attempts).unwrap(),
        backoff: wdrr_scheduler_core::RetryBackoff::new(delay, delay).unwrap(),
        jitter: samples,
    }
}
async fn retry_fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    Ok(f)
}
async fn snapshot(pool: &PgPool) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a))::text").fetch_one(pool).await
}
async fn inject_retry(
    f: &PostgresFixture,
    stage: &str,
    state: &str,
    failures: u16,
) -> Result<(), sqlx::Error> {
    let predicate = match stage {
        "claim" => "NEW.claim_generation > OLD.claim_generation",
        "ack" => "OLD.published_at IS NULL AND NEW.published_at IS NOT NULL",
        _ => panic!("unknown synthetic stage"),
    };
    assert!(["40001", "40P01", "23505", "08006"].contains(&state));
    sqlx::raw_sql(&format!("CREATE SEQUENCE dispatch_retry_calls; CREATE FUNCTION dispatch_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF {predicate} THEN IF nextval('dispatch_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE='{state}'; END IF; END IF; RETURN NEW; END $$; CREATE TRIGGER dispatch_retry_fault BEFORE UPDATE ON scheduler_outbox FOR EACH ROW EXECUTE FUNCTION dispatch_retry_fault()")) .execute(&f.pool).await?;
    Ok(())
}
async fn retry_calls(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM dispatch_retry_calls")
        .fetch_one(&f.pool)
        .await
}
struct SnapshotPublisher {
    pool: PgPool,
    calls: AtomicUsize,
    observed: std::sync::Mutex<Option<String>>,
}
impl SnapshotPublisher {
    fn new(pool: PgPool) -> Self {
        Self {
            pool,
            calls: AtomicUsize::new(0),
            observed: std::sync::Mutex::new(None),
        }
    }
}
impl OutboxPublisher for SnapshotPublisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.delivery_id.as_str(), "delivery");
            assert_eq!(envelope.body, [1, 2, 3]);
            let state = snapshot(&self.pool).await.unwrap();
            *self.observed.lock().unwrap() = Some(state);
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

// Each fault needs fresh tables, sequences and triggers. Expose every
// combination as one test so a dedicated database URL suffices per run.
macro_rules! retry_case {
    ($name:ident, $case:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
        async fn $name() -> Result<(), Box<dyn std::error::Error>> {
            $case.await
        }
    };
}

retry_case!(
    claim_serialization_retry_publishes_once,
    abort_retry_publishes_once("claim", "40001")
);
retry_case!(
    claim_deadlock_retry_publishes_once,
    abort_retry_publishes_once("claim", "40P01")
);
retry_case!(
    ack_serialization_retry_publishes_once,
    abort_retry_publishes_once("ack", "40001")
);
retry_case!(
    ack_deadlock_retry_publishes_once,
    abort_retry_publishes_once("ack", "40P01")
);

async fn abort_retry_publishes_once(
    stage: &str,
    state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    inject_retry(&f, stage, state, 1).await?;
    let samples = Arc::new(RetrySamples::default());
    let dispatcher = PostgresOutboxDispatcher::with_transaction_retry(
        f.pool.clone(),
        retry_policy(samples.clone(), 3, Duration::from_millis(1)),
    );
    let publisher = ProbePublisher {
        pool: f.pool.clone(),
        fail_once: AtomicUsize::new(1),
        seen: AtomicUsize::new(0),
    };
    assert!(
        matches!(dispatcher.dispatch_one(&publisher,Duration::from_secs(30)).await?,OutboxDispatchOutcome::Published{delivery_id} if delivery_id.as_str()=="delivery")
    );
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    assert_eq!(retry_calls(&f).await?, 2);
    let row:(i64,bool,bool)=sqlx::query_as("SELECT claim_generation,published_at IS NOT NULL,claim_expires_at IS NULL FROM scheduler_outbox").fetch_one(&f.pool).await?;
    assert_eq!(row, (1, true, true));
    let committed = snapshot(&f.pool).await?;
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(30))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    assert_eq!(snapshot(&f.pool).await?, committed);
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);
    Ok(())
}

retry_case!(
    claim_retry_exhaustion_never_replays_publication,
    never_replay_publication("claim", "40001", true, 2, 1)
);
retry_case!(
    claim_unique_violation_never_replays_publication,
    never_replay_publication("claim", "23505", true, 1, 0)
);
retry_case!(
    claim_connection_loss_never_replays_publication,
    never_replay_publication("claim", "08006", true, 1, 0)
);
retry_case!(
    claim_without_retry_policy_never_replays_publication,
    never_replay_publication("claim", "40P01", false, 1, 0)
);
retry_case!(
    ack_retry_exhaustion_never_replays_publication,
    never_replay_publication("ack", "40001", true, 2, 1)
);
retry_case!(
    ack_unique_violation_never_replays_publication,
    never_replay_publication("ack", "23505", true, 1, 0)
);
retry_case!(
    ack_connection_loss_never_replays_publication,
    never_replay_publication("ack", "08006", true, 1, 0)
);
retry_case!(
    ack_without_retry_policy_never_replays_publication,
    never_replay_publication("ack", "40P01", false, 1, 0)
);

async fn never_replay_publication(
    stage: &str,
    state: &str,
    configured: bool,
    count: i64,
    sampled: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    inject_retry(&f, stage, state, 10).await?;
    let samples = Arc::new(RetrySamples::default());
    let dispatcher = if configured {
        PostgresOutboxDispatcher::with_transaction_retry(
            f.pool.clone(),
            retry_policy(samples.clone(), 2, Duration::from_millis(1)),
        )
    } else {
        PostgresOutboxDispatcher::new(f.pool.clone())
    };
    let publisher = SnapshotPublisher::new(f.pool.clone());
    let before = snapshot(&f.pool).await?;
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(30))
            .await,
        Err(OutboxDispatchError::Unavailable)
    );
    if stage == "claim" {
        assert_eq!(snapshot(&f.pool).await?, before);
        assert_eq!(publisher.calls.load(Ordering::SeqCst), 0);
    } else {
        assert_eq!(
            snapshot(&f.pool).await?,
            publisher.observed.lock().unwrap().clone().unwrap()
        );
        assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
        let row:(i64,bool,bool)=sqlx::query_as("SELECT claim_generation,published_at IS NULL,claim_expires_at IS NOT NULL FROM scheduler_outbox").fetch_one(&f.pool).await?;
        assert_eq!(row, (1, true, true));
    }
    assert_eq!(retry_calls(&f).await?, count);
    assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
    Ok(())
}

retry_case!(
    competing_publication_during_claim_backoff_stops_retry,
    claim_backoff(false)
);
retry_case!(dropping_claim_backoff_stops_retry, claim_backoff(true));

async fn claim_backoff(drop_future: bool) -> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    inject_retry(&f, "claim", "40001", 1).await?;
    let samples = Arc::new(RetrySamples::default());
    let dispatcher = PostgresOutboxDispatcher::with_transaction_retry(
        f.pool.clone(),
        retry_policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let publisher = SnapshotPublisher::new(f.pool.clone());
    let before = snapshot(&f.pool).await?;
    let mut future = Box::pin(dispatcher.dispatch_one(&publisher, Duration::from_secs(30)));
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    assert_eq!(snapshot(&f.pool).await?, before);
    if drop_future {
        drop(future);
        tokio::time::sleep(Duration::from_millis(550)).await;
        assert_eq!(snapshot(&f.pool).await?, before);
        assert_eq!(retry_calls(&f).await?, 1);
    } else {
        let other = SnapshotPublisher::new(f.pool.clone());
        assert!(matches!(
            PostgresOutboxDispatcher::new(f.pool.clone())
                .dispatch_one(&other, Duration::from_secs(30))
                .await?,
            OutboxDispatchOutcome::Published { .. }
        ));
        let committed = snapshot(&f.pool).await?;
        assert_eq!(future.await?, OutboxDispatchOutcome::Idle);
        assert_eq!(snapshot(&f.pool).await?, committed);
        assert_eq!(other.calls.load(Ordering::SeqCst), 1);
    }
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

retry_case!(ack_backoff_drop_does_not_republish, ack_backoff("drop"));
retry_case!(ack_backoff_expiry_does_not_republish, ack_backoff("expiry"));
retry_case!(
    ack_backoff_takeover_does_not_republish,
    ack_backoff("takeover")
);

async fn ack_backoff(race: &str) -> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    inject_retry(&f, "ack", "40P01", 1).await?;
    let samples = Arc::new(RetrySamples::default());
    let dispatcher = PostgresOutboxDispatcher::with_transaction_retry(
        f.pool.clone(),
        retry_policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let publisher = SnapshotPublisher::new(f.pool.clone());
    let mut future = Box::pin(dispatcher.dispatch_one(&publisher, Duration::from_secs(30)));
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        snapshot(&f.pool).await?,
        publisher.observed.lock().unwrap().clone().unwrap()
    );
    if race == "drop" {
        let before = snapshot(&f.pool).await?;
        drop(future);
        tokio::time::sleep(Duration::from_millis(550)).await;
        assert_eq!(snapshot(&f.pool).await?, before);
        assert_eq!(retry_calls(&f).await?, 1);
        return Ok(());
    }
    sqlx::query(
        "UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()-interval '1 second'",
    )
    .execute(&f.pool)
    .await?;
    if race == "takeover" {
        let other = SnapshotPublisher::new(f.pool.clone());
        assert!(matches!(
            PostgresOutboxDispatcher::new(f.pool.clone())
                .dispatch_one(&other, Duration::from_secs(30))
                .await?,
            OutboxDispatchOutcome::Published { .. }
        ));
        assert_eq!(other.calls.load(Ordering::SeqCst), 1);
    }
    let committed = snapshot(&f.pool).await?;
    assert!(
        matches!(future.await?,OutboxDispatchOutcome::LeaseLost{delivery_id} if delivery_id.as_str()=="delivery")
    );
    assert_eq!(snapshot(&f.pool).await?, committed);
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn publisher_failure_and_invalid_lease_do_not_sample_database_retries()
-> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    inject_retry(&f, "ack", "40001", 10).await?;
    let samples = Arc::new(RetrySamples::default());
    let dispatcher = PostgresOutboxDispatcher::with_transaction_retry(
        f.pool.clone(),
        retry_policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let publisher = ProbePublisher {
        pool: f.pool.clone(),
        fail_once: AtomicUsize::new(0),
        seen: AtomicUsize::new(0),
    };
    let before = snapshot(&f.pool).await?;
    assert_eq!(
        dispatcher.dispatch_one(&publisher, Duration::ZERO).await,
        Err(OutboxDispatchError::InvalidLease)
    );
    assert_eq!(snapshot(&f.pool).await?, before);
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 0);
    assert!(matches!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(30))
            .await?,
        OutboxDispatchOutcome::PublishFailed { .. }
    ));
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    let invoked: bool = sqlx::query_scalar("SELECT is_called FROM dispatch_retry_calls")
        .fetch_one(&f.pool)
        .await?;
    assert!(!invoked);
    let committed = snapshot(&f.pool).await?;
    assert_eq!(
        dispatcher
            .dispatch_one(&publisher, Duration::from_secs(30))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    assert_eq!(snapshot(&f.pool).await?, committed);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn future_delivery_becomes_ready_for_health_and_dispatch_together()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{OutboxHealthInspectionRepository, OutboxHealthLimit};
    use wdrr_scheduler_postgres::PostgresInspectionRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    sqlx::query("UPDATE scheduler_outbox SET created_at=statement_timestamp()+interval '1 hour'")
        .execute(&f.pool)
        .await?;
    let inspector = PostgresInspectionRepository::new(f.pool.clone());
    let dispatcher = PostgresOutboxDispatcher::new(f.pool.clone());
    let publisher = ProbePublisher {
        pool: f.pool.clone(),
        fail_once: AtomicUsize::new(1),
        seen: AtomicUsize::new(0),
    };
    let limit = OutboxHealthLimit::new(1)?;
    let lease = Duration::from_secs(30);
    let h = inspector.backlog_health(limit).await?;
    assert!(h.complete);
    assert_eq!(
        (
            h.sampled_count,
            h.not_yet_eligible,
            h.ready_to_claim,
            h.claimed,
            h.generation_exhausted
        ),
        (1, 1, 0, 0, 0)
    );
    assert_eq!(
        dispatcher.dispatch_one(&publisher, lease).await?,
        OutboxDispatchOutcome::Idle
    );
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 0);
    sqlx::query("UPDATE scheduler_outbox SET created_at=statement_timestamp()")
        .execute(&f.pool)
        .await?;
    let h = inspector.backlog_health(limit).await?;
    assert_eq!((h.not_yet_eligible, h.ready_to_claim), (0, 1));
    assert!(matches!(
        dispatcher.dispatch_one(&publisher, lease).await?,
        OutboxDispatchOutcome::Published { .. }
    ));
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);
    assert_eq!(inspector.backlog_health(limit).await?.sampled_count, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn lock_only_wait_across_expiry_loses_acknowledgement()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let dispatcher = PostgresOutboxDispatcher::new(fixture.pool.clone());
    let (publisher, task) = start_slow_dispatch(dispatcher, Duration::from_secs(1)).await?;
    let mut tx = fixture.pool.begin().await?;
    let deadline: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT claim_expires_at FROM scheduler_outbox FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
    publisher.release.notify_one();
    support::postgres::wait_for_lock_waiter(&mut tx).await?;
    sqlx::query("SELECT pg_sleep_until($1)")
        .bind(deadline)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(matches!(
        tokio::time::timeout(DISPATCH_WAIT, task).await???,
        OutboxDispatchOutcome::LeaseLost { .. }
    ));
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
    let unpublished: bool = sqlx::query_scalar("SELECT published_at IS NULL FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert!(unpublished);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn superseded_acknowledgement_skips_the_delivery_lock()
-> Result<(), Box<dyn std::error::Error>> {
    stale_acknowledgement_skips_lock(
        "UPDATE scheduler_outbox SET claim_generation=claim_generation+1",
    )
    .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn published_acknowledgement_skips_the_delivery_lock()
-> Result<(), Box<dyn std::error::Error>> {
    stale_acknowledgement_skips_lock(
        "UPDATE scheduler_outbox SET published_at=clock_timestamp(), claim_expires_at=NULL",
    )
    .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expired_acknowledgement_skips_the_delivery_lock() -> Result<(), Box<dyn std::error::Error>>
{
    stale_acknowledgement_skips_lock(
        "UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()-interval '1 second'",
    )
    .await
}

async fn stale_acknowledgement_skips_lock(stale: &str) -> Result<(), Box<dyn std::error::Error>> {
    let f = retry_fixture().await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    sqlx::query("SET lock_timeout = '200ms'")
        .execute(&pool)
        .await?;
    let dispatcher = PostgresOutboxDispatcher::new(pool);
    let (publisher, task) = start_slow_dispatch(dispatcher, Duration::from_secs(30)).await?;
    sqlx::query(stale).execute(&f.pool).await?;
    let before = snapshot(&f.pool).await?;
    let mut blocker = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_outbox FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await?;
    publisher.release.notify_one();
    assert!(matches!(
        tokio::time::timeout(DISPATCH_WAIT, task).await???,
        OutboxDispatchOutcome::LeaseLost { .. }
    ));
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
    blocker.commit().await?;
    assert_eq!(snapshot(&f.pool).await?, before);
    Ok(())
}
