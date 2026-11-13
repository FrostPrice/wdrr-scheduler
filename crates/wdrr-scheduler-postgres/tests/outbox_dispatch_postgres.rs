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

struct SlowPublisher {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    calls: AtomicUsize,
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
    let publisher = Arc::new(SlowPublisher {
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let first_dispatcher = dispatcher.clone();
    let first_publisher = publisher.clone();
    let first = tokio::spawn(async move {
        first_dispatcher
            .dispatch_one(first_publisher.as_ref(), Duration::from_secs(3600))
            .await
    });
    publisher.entered.notified().await;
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
        first.await??,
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
