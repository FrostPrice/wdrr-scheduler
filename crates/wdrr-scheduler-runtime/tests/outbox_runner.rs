#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use postgres::PostgresFixture;
use tokio::sync::{Notify, watch};
use wdrr_scheduler_core::{
    ErrorCode, OutboxEnvelope, OutboxPublisher, PublishError, PublishFuture,
};
use wdrr_scheduler_postgres::{PostgresOutboxDispatcher, migrate_postgres};
use wdrr_scheduler_runtime::{OutboxRunError, OutboxRunSettings, OutboxRunner};

struct FailsOnce {
    calls: AtomicUsize,
    stop: watch::Sender<bool>,
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 2, 2, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 2, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body) VALUES ('delivery', 'job', 1, 'job.succeeded', 1, ''::bytea)").execute(&fixture.pool).await?;
    Ok(())
}

impl OutboxPublisher for FailsOnce {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.delivery_id.as_str(), "delivery");
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                Err(PublishError::new(
                    ErrorCode::new("synthetic-failure").unwrap(),
                ))
            } else {
                self.stop.send(true).unwrap();
                Ok(())
            }
        })
    }
}

#[test]
fn settings_reject_invalid_timing() {
    let lease = Duration::from_secs(1);
    let timeout = Duration::from_millis(500);
    let delay = Duration::from_millis(10);
    assert_eq!(
        OutboxRunSettings::new(Duration::from_nanos(1), timeout, delay, delay),
        Err(OutboxRunError::InvalidLease)
    );
    assert_eq!(
        OutboxRunSettings::new(lease, lease, delay, delay),
        Err(OutboxRunError::InvalidDispatchTimeout)
    );
    assert_eq!(
        OutboxRunSettings::new(lease, timeout, Duration::ZERO, delay),
        Err(OutboxRunError::InvalidPollDelay)
    );
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn runner_retries_a_failed_delivery_then_stops_after_acknowledgement()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let publisher = FailsOnce {
        calls: AtomicUsize::new(0),
        stop: stop_tx,
    };
    let settings = OutboxRunSettings::new(
        Duration::from_millis(500),
        Duration::from_millis(250),
        Duration::from_millis(5),
        Duration::from_millis(5),
    )?;
    let runner = OutboxRunner::new(
        PostgresOutboxDispatcher::new(fixture.pool.clone()),
        settings,
    );
    tokio::time::timeout(Duration::from_secs(5), runner.run(&publisher, &mut stop_rx)).await??;
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 2);
    let (generation, published): (i64, bool) = sqlx::query_as("SELECT claim_generation, published_at IS NOT NULL FROM scheduler_outbox WHERE delivery_id = 'delivery'").fetch_one(&fixture.pool).await?;
    assert_eq!((generation, published), (2, true));
    Ok(())
}

struct NeverReturns {
    entered: Notify,
}

impl OutboxPublisher for NeverReturns {
    fn publish<'a>(&'a self, _: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            std::future::pending::<Result<(), PublishError>>().await
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shutdown_bounds_a_stalled_publish_and_leaves_its_claim_unacknowledged()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let publisher = NeverReturns {
        entered: Notify::new(),
    };
    let settings = OutboxRunSettings::new(
        Duration::from_secs(1),
        Duration::from_millis(100),
        Duration::from_millis(5),
        Duration::from_millis(5),
    )?;
    let runner = OutboxRunner::new(
        PostgresOutboxDispatcher::new(fixture.pool.clone()),
        settings,
    );
    let (stop_tx, mut stop_rx) = watch::channel(false);
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(runner.run(&publisher, &mut stop_rx), async {
            publisher.entered.notified().await;
            stop_tx.send(true).unwrap();
        })
        .0
    })
    .await??;
    let (generation, published): (i64, bool) = sqlx::query_as(
        "SELECT claim_generation, published_at IS NOT NULL FROM scheduler_outbox WHERE delivery_id = 'delivery'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!((generation, published), (1, false));
    Ok(())
}
