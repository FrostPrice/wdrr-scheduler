mod support {
    pub mod postgres;
}
use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AdmissionRepository, ApplicationReferenceId, EffectiveUserId, JobCost, JobId,
    JobInspectionRepository, JobPayload, NamespaceId, NewJob, PartitionKey, ProviderId,
    StoredJobState, TenantId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresInspectionRepository, migrate_postgres,
};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for id in ["first", "second"] {
        admission
            .admit(&NewJob {
                id: JobId::new(id)?,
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
                    bytes: vec![9],
                },
                expires_at: SystemTime::now() + Duration::from_secs(3600),
            })
            .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn job_inspection_reports_fifo_and_all_unleased_states_without_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    assert!(repository.job(&JobId::new("missing")?).await?.is_none());
    let first = repository.job(&JobId::new("first")?).await?.unwrap();
    let second = repository.job(&JobId::new("second")?).await?.unwrap();
    assert_eq!(first.sequence, 1);
    assert_eq!(second.sequence, 2);
    assert!(first.is_queue_head);
    assert!(!second.is_queue_head);
    assert_eq!(first.attempt_count, 0);
    assert_eq!(first.transition_version, 0);
    assert!(first.lease.is_none());
    assert!(first.admitted_at <= first.expires_at);
    for (value, expected) in [
        ("pending", StoredJobState::Pending),
        ("retry_wait", StoredJobState::RetryWait),
        ("succeeded", StoredJobState::Succeeded),
        ("failed", StoredJobState::Failed),
        ("expired", StoredJobState::Expired),
        ("cancelled", StoredJobState::Cancelled),
        ("sidelined", StoredJobState::Sidelined),
    ] {
        sqlx::query("UPDATE scheduler_jobs SET state = $1 WHERE job_id = 'second'")
            .bind(value)
            .execute(&fixture.pool)
            .await?;
        let summary = repository.job(&JobId::new("second")?).await?.unwrap();
        assert_eq!(summary.state, expected);
        assert!(!summary.is_queue_head);
        assert!(summary.lease.is_none());
    }
    let counters: (i64, i64, i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), (SELECT pending_count FROM scheduler_partitions), (SELECT pending_count FROM scheduler_user_queues), (SELECT count(*) FROM scheduler_audit)").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (2, 2, 2, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn inspection_retains_expired_started_lease_metadata_without_token()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', lease_token = 'synthetic-secret-token', claimed_at = clock_timestamp() - interval '3 minutes', lease_expires_at = clock_timestamp() - interval '1 minute', handoff_expires_at = clock_timestamp() - interval '2 minutes', max_lease_expires_at = clock_timestamp() + interval '1 minute', attempt_started_at = clock_timestamp() - interval '2 minutes', previous_attempts = 1, cancellation_requested = true, transition_version = 2 WHERE job_id = 'first'").execute(&fixture.pool).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let summary = repository.job(&JobId::new("first")?).await?.unwrap();
    assert_eq!(summary.state, StoredJobState::Leased);
    assert_eq!(summary.attempt_count, 1);
    assert_eq!(summary.transition_version, 2);
    assert!(summary.cancellation_requested);
    let lease = summary.lease.as_ref().unwrap();
    assert_eq!(lease.worker.as_str(), "worker");
    assert!(lease.expires_at < SystemTime::now());
    assert!(lease.attempt_started_at.is_some());
    assert!(lease.max_expires_at.is_some());
    assert!(!format!("{summary:?}").contains("synthetic-secret-token"));
    sqlx::query("UPDATE scheduler_jobs SET attempt_started_at = NULL, previous_attempts = 0 WHERE job_id = 'first'").execute(&fixture.pool).await?;
    assert!(
        repository
            .job(&JobId::new("first")?)
            .await?
            .unwrap()
            .lease
            .unwrap()
            .attempt_started_at
            .is_none()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn job_inspection_works_with_read_only_database_transactions()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let repository = PostgresInspectionRepository::new(pool.clone());
    assert!(repository.job(&JobId::new("first")?).await?.is_some());
    assert!(
        sqlx::query("UPDATE scheduler_jobs SET transition_version = transition_version + 1")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
    Ok(())
}

async fn seed_deliveries(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    for (version, generation, seconds, published) in [
        (1_i64, 0_i64, None, false),
        (2, 1, Some(3600_i64), false),
        (3, 2, Some(-3600), false),
        (4, 3, Some(3600), true),
        (5, i64::MAX, Some(-3600), false),
        (6, i64::MAX, Some(3600), false),
    ] {
        sqlx::query("INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body, claim_generation, claim_expires_at, published_at, created_at) VALUES ($1, 'first', $2, 'job.updated', 1, $3, $4, clock_timestamp() + $5::bigint * interval '1 second', CASE WHEN $6 THEN clock_timestamp() ELSE NULL END, clock_timestamp() - $2::bigint * interval '1 second')")
            .bind(format!("delivery-{version}")).bind(version).bind(b"opaque-event-body".as_slice())
            .bind(generation).bind(seconds).bind(published).execute(&fixture.pool).await?;
    }
    sqlx::query("INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body) VALUES ('other-delivery', 'second', 1, 'job.updated', 1, ''::bytea)").execute(&fixture.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn delivery_inspection_reports_publication_claim_and_generation_states()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        DeliveryInspectionPage, DeliveryPublicationState as State, JobDeliveryInspectionRepository,
    };
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let rows = repository
        .job_deliveries(
            &JobId::new("first")?,
            &DeliveryInspectionPage::new(None, 100)?,
        )
        .await?;
    assert_eq!(
        rows.iter()
            .map(|row| row.publication_state)
            .collect::<Vec<_>>(),
        [
            State::Pending,
            State::Claimed,
            State::ClaimExpired,
            State::Published,
            State::GenerationExhausted,
            State::Claimed
        ]
    );
    assert!(
        rows.iter()
            .all(|row| row.observed_at == rows[0].observed_at)
    );
    assert!(rows[0].created_at > rows[1].created_at);
    for row in &rows {
        assert_eq!(row.job_id.as_str(), "first");
        assert_eq!(row.body_size, b"opaque-event-body".len() as u64);
        assert!(!format!("{row:?}").contains("opaque-event-body"));
    }
    let claims: Vec<(i64, Option<chrono::DateTime<chrono::Utc>>)> = sqlx::query_as("SELECT claim_generation, claim_expires_at FROM scheduler_outbox WHERE job_id = 'first' ORDER BY transition_version").fetch_all(&fixture.pool).await?;
    assert_eq!(claims[0], (0, None));
    assert_eq!(claims[4].0, i64::MAX);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn delivery_history_pages_by_version_and_does_not_freeze_later_pages()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{DeliveryInspectionPage, JobDeliveryInspectionRepository};
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let id = JobId::new("first")?;
    let first = repository
        .job_deliveries(&id, &DeliveryInspectionPage::new(None, 2)?)
        .await?;
    assert_eq!(
        first
            .iter()
            .map(|row| row.transition_version.get())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    sqlx::query("INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body) VALUES ('later-delivery', 'first', 7, 'job.updated', 1, ''::bytea)").execute(&fixture.pool).await?;
    let mut versions = vec![1, 2];
    let mut after = first.last().map(|row| row.transition_version);
    loop {
        let rows = repository
            .job_deliveries(&id, &DeliveryInspectionPage::new(after, 2)?)
            .await?;
        if rows.is_empty() {
            break;
        }
        assert!(rows.len() <= 2);
        versions.extend(rows.iter().map(|row| row.transition_version.get()));
        after = rows.last().map(|row| row.transition_version);
    }
    assert_eq!(versions, [1, 2, 3, 4, 5, 6, 7]);
    assert!(
        repository
            .job_deliveries(
                &JobId::new("missing")?,
                &DeliveryInspectionPage::new(None, 1)?
            )
            .await?
            .is_empty()
    );
    let other = repository
        .job_deliveries(
            &JobId::new("second")?,
            &DeliveryInspectionPage::new(None, 100)?,
        )
        .await?;
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].id.as_str(), "other-delivery");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn delivery_inspection_is_read_only_and_sanitizes_invalid_claim_state()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        DeliveryInspectionPage, InspectionError, JobDeliveryInspectionRepository,
    };
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let repository = PostgresInspectionRepository::new(pool.clone());
    let page = DeliveryInspectionPage::new(None, 100)?;
    assert_eq!(
        repository
            .job_deliveries(&JobId::new("first")?, &page)
            .await?
            .len(),
        6
    );
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at = clock_timestamp() WHERE delivery_id = 'delivery-1'").execute(&fixture.pool).await?;
    assert_eq!(
        repository
            .job_deliveries(&JobId::new("first")?, &page)
            .await,
        Err(InspectionError::InconsistentState)
    );
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unpublished_pages_preserve_ties_and_resume_after_publication()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        OutboxBacklogCursor, OutboxBacklogInspectionRepository, OutboxBacklogPage,
    };
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    sqlx::query("UPDATE scheduler_outbox SET created_at = '2020-01-01 00:00:00.123456+00' WHERE job_id = 'first'").execute(&fixture.pool).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let first = repository
        .unpublished_deliveries(&OutboxBacklogPage::new(None, 2)?)
        .await?;
    assert_eq!(
        first.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["delivery-1", "delivery-2"]
    );
    let last = first.last().unwrap();
    let mut cursor = Some(OutboxBacklogCursor {
        created_at: last.created_at,
        delivery_id: last.id.clone(),
    });
    sqlx::query("UPDATE scheduler_outbox SET published_at = clock_timestamp() WHERE delivery_id = 'delivery-2'").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body, created_at) VALUES ('delivery-2a', 'first', 7, 'job.updated', 1, ''::bytea, '2020-01-01 00:00:00.123456+00')").execute(&fixture.pool).await?;
    let mut ids = first
        .iter()
        .map(|row| row.id.as_str().to_owned())
        .collect::<Vec<_>>();
    loop {
        let rows = repository
            .unpublished_deliveries(&OutboxBacklogPage::new(cursor, 2)?)
            .await?;
        if rows.is_empty() {
            break;
        }
        assert!(rows.len() <= 2);
        assert!(rows.iter().all(|row| row.published_at.is_none()));
        ids.extend(rows.iter().map(|row| row.id.as_str().to_owned()));
        cursor = rows.last().map(|row| OutboxBacklogCursor {
            created_at: row.created_at,
            delivery_id: row.id.clone(),
        });
    }
    assert_eq!(
        ids,
        [
            "delivery-1",
            "delivery-2",
            "delivery-2a",
            "delivery-3",
            "delivery-5",
            "delivery-6",
            "other-delivery"
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn backlog_cursor_rejects_rounding_and_supports_pre_epoch_dates()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        DeliveryId, InspectionError, OutboxBacklogCursor, OutboxBacklogInspectionRepository,
        OutboxBacklogPage,
    };
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let page = |created_at| {
        OutboxBacklogPage::new(
            Some(OutboxBacklogCursor {
                created_at,
                delivery_id: DeliveryId::new("delivery").unwrap(),
            }),
            1,
        )
        .unwrap()
    };
    assert_eq!(
        repository
            .unpublished_deliveries(&page(SystemTime::UNIX_EPOCH + Duration::from_nanos(1)))
            .await,
        Err(InspectionError::InvalidCursor)
    );
    if let Some(out_of_range) =
        SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(9_000_000_000_000))
    {
        assert_eq!(
            repository.unpublished_deliveries(&page(out_of_range)).await,
            Err(InspectionError::InvalidCursor)
        );
    }
    assert_eq!(
        repository
            .unpublished_deliveries(&page(SystemTime::UNIX_EPOCH - Duration::from_secs(1)))
            .await?
            .len(),
        1
    );
    let first: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT 'J0'::timestamp AT TIME ZONE 'UTC'")
            .fetch_one(&fixture.pool)
            .await?;
    if let Some(earliest) =
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_secs(first.timestamp().unsigned_abs()))
    {
        assert_eq!(
            repository
                .unpublished_deliveries(&page(earliest))
                .await?
                .len(),
            1
        );
        // Validation must precede pool acquisition, including during an outage.
        fixture.pool.close().await;
        if let Some(underflow) = earliest.checked_sub(Duration::from_micros(1)) {
            assert_eq!(
                repository.unpublished_deliveries(&page(underflow)).await,
                Err(InspectionError::InvalidCursor)
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn backlog_browsing_works_in_read_only_transactions() -> Result<(), Box<dyn std::error::Error>>
{
    use wdrr_scheduler_core::{OutboxBacklogInspectionRepository, OutboxBacklogPage};
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let repository = PostgresInspectionRepository::new(pool.clone());
    assert_eq!(
        repository
            .unpublished_deliveries(&OutboxBacklogPage::new(None, 100)?)
            .await?
            .len(),
        6
    );
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn backlog_health_distinguishes_full_and_partial_prefix_counts()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{OutboxHealthInspectionRepository, OutboxHealthLimit};
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    sqlx::query("UPDATE scheduler_outbox SET created_at = '2020-01-01 00:00:00+00'::timestamptz - transition_version * interval '1 second' WHERE job_id = 'first'").execute(&fixture.pool).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let partial = repository
        .backlog_health(OutboxHealthLimit::new(1)?)
        .await?;
    assert_eq!((partial.sampled_count, partial.complete), (1, false));
    assert_eq!(
        (
            partial.ready_to_claim,
            partial.claimed,
            partial.generation_exhausted
        ),
        (0, 1, 0)
    );
    let full = repository
        .backlog_health(OutboxHealthLimit::new(6)?)
        .await?;
    assert_eq!((full.sampled_count, full.complete), (6, true));
    assert_eq!(
        (full.ready_to_claim, full.claimed, full.generation_exhausted),
        (3, 2, 1)
    );
    assert_eq!(full.not_yet_eligible, 0);
    assert_eq!(full.oldest_created_at, partial.oldest_created_at);
    assert!(full.oldest_created_at.unwrap() <= full.observed_at);
    let five = repository
        .backlog_health(OutboxHealthLimit::new(5)?)
        .await?;
    assert_eq!((five.sampled_count, five.complete), (5, false));
    assert_eq!(
        (five.ready_to_claim, five.claimed, five.generation_exhausted),
        (2, 2, 1)
    );
    sqlx::query("UPDATE scheduler_outbox SET created_at = statement_timestamp()+interval '1 hour' WHERE published_at IS NULL").execute(&fixture.pool).await?;
    let skewed = repository
        .backlog_health(OutboxHealthLimit::new(5)?)
        .await?;
    assert!(!skewed.complete);
    assert_eq!(skewed.sampled_count, 5);
    // The lookahead is the other unclaimed delivery. The expired reusable
    // claim stays ready even when its creation time is in the future.
    assert_eq!(
        (
            skewed.ready_to_claim,
            skewed.not_yet_eligible,
            skewed.claimed,
            skewed.generation_exhausted
        ),
        (1, 1, 2, 1)
    );
    let full = repository
        .backlog_health(OutboxHealthLimit::new(6)?)
        .await?;
    assert_eq!(
        (
            full.ready_to_claim,
            full.not_yet_eligible,
            full.claimed,
            full.generation_exhausted
        ),
        (1, 2, 2, 1)
    );
    assert_eq!(
        repository
            .backlog_health(OutboxHealthLimit::new(1000)?)
            .await?
            .sampled_count,
        6
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn empty_backlog_health_has_observation_time_and_no_oldest_delivery()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{OutboxHealthInspectionRepository, OutboxHealthLimit};
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repository = PostgresInspectionRepository::new(fixture.pool.clone());
    let empty = repository
        .backlog_health(OutboxHealthLimit::new(1)?)
        .await?;
    assert_eq!(
        (empty.sampled_count, empty.complete, empty.oldest_created_at),
        (0, true, None)
    );
    assert_eq!(
        (
            empty.ready_to_claim,
            empty.claimed,
            empty.generation_exhausted
        ),
        (0, 0, 0)
    );
    assert!(empty.observed_at > SystemTime::UNIX_EPOCH);
    seed_deliveries(&fixture).await?;
    sqlx::query("UPDATE scheduler_outbox SET published_at = clock_timestamp()")
        .execute(&fixture.pool)
        .await?;
    let published = repository
        .backlog_health(OutboxHealthLimit::new(1)?)
        .await?;
    assert_eq!(
        (
            published.sampled_count,
            published.complete,
            published.oldest_created_at
        ),
        (0, true, None)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn backlog_health_is_read_only_and_rejects_invalid_sampled_claims()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        InspectionError, OutboxHealthInspectionRepository, OutboxHealthLimit,
    };
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    seed_deliveries(&fixture).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let repository = PostgresInspectionRepository::new(pool.clone());
    let limit = OutboxHealthLimit::new(6)?;
    assert_eq!(repository.backlog_health(limit).await?.sampled_count, 6);
    sqlx::query(
        "UPDATE scheduler_outbox SET claim_generation = 0 WHERE delivery_id = 'delivery-6'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository.backlog_health(limit).await,
        Err(InspectionError::InconsistentState)
    );
    pool.close().await;
    assert_eq!(
        repository.backlog_health(limit).await,
        Err(InspectionError::Unavailable)
    );
    Ok(())
}
