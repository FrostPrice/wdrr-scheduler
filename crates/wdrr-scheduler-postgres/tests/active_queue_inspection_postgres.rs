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

fn key(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}
fn job(user: &str, provider: &str) -> NewJob {
    NewJob {
        id: JobId::new(format!("{provider}-{user}")).unwrap(),
        partition: key(provider),
        effective_user: EffectiveUserId::new(user).unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request").unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1, 2, 3],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (100)")
        .execute(&fixture.pool)
        .await?;
    for provider in ["provider", "other", "empty"] {
        sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', $1, 1, 'provider', 1, 1, 2, 2, 2, 16, 100, 10, 1, 2, 2)").bind(provider).execute(&fixture.pool).await?;
    }
    // An inactive queue sorts before all later admitted active queues.
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight) VALUES ('sample', 'tenant', 'provider', 'inactive', 1)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for user in ["a", "b", "c", "d"] {
        admission.admit(&job(user, "provider")).await?;
    }
    admission.admit(&job("a", "other")).await?;
    Ok(())
}
fn names(page: &ActiveQueueSnapshot) -> Vec<&str> {
    page.queues
        .iter()
        .map(|q| q.effective_user.as_str())
        .collect()
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn active_pages_preserve_ring_order_scope_and_head_states()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_user_queues SET held = true WHERE provider = 'provider' AND effective_user = 'b'").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'retry_wait', ready_at = clock_timestamp() + interval '1 hour', previous_attempts = 1 WHERE job_id = 'provider-c'").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'leased', lease_token = 'token', lease_owner = 'worker', claimed_at = clock_timestamp(), lease_expires_at = clock_timestamp() + interval '1 hour', handoff_expires_at = clock_timestamp() + interval '1 minute', max_lease_expires_at = clock_timestamp() + interval '2 hours' WHERE job_id = 'provider-a'").execute(&fixture.pool).await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET in_flight = 1, unstarted = 1 WHERE provider = 'provider'",
    )
    .execute(&fixture.pool)
    .await?;
    let before: (i64, i32, i32, Option<i64>, i64) = sqlx::query_as("SELECT pending_count, in_flight, unstarted, ring_cursor, ring_turn FROM scheduler_partitions WHERE provider = 'provider'").fetch_one(&fixture.pool).await?;
    let first = repo
        .active_queues(&key("provider"), &ActiveQueuePage::new(None, 2)?)
        .await?
        .unwrap();
    assert_eq!(names(&first), ["a", "b"]);
    assert_eq!(
        first.queues[0].head.as_ref().unwrap().state,
        StoredJobState::Leased
    );
    assert!(first.queues[1].held);
    assert_eq!(
        first.next_after_ring_position,
        Some(first.queues[1].ring_position)
    );
    let second = repo
        .active_queues(
            &key("provider"),
            &ActiveQueuePage::new(first.next_after_ring_position, 2)?,
        )
        .await?
        .unwrap();
    assert_eq!(names(&second), ["c", "d"]);
    assert_eq!(
        second.queues[0].head.as_ref().unwrap().state,
        StoredJobState::RetryWait
    );
    assert!(second.queues[0].head.as_ref().unwrap().ready_at > second.observed_at);
    assert_eq!(second.next_after_ring_position, None); // Exact-size final page.
    assert_eq!(
        repo.active_queues(&key("other"), &ActiveQueuePage::new(None, 100)?)
            .await?
            .unwrap()
            .queues[0]
            .head
            .as_ref()
            .unwrap()
            .id,
        JobId::new("other-a")?
    );
    assert_eq!(
        repo.active_queues(&key("missing"), &ActiveQueuePage::new(None, 1)?)
            .await?,
        None
    );
    let empty = repo
        .active_queues(&key("empty"), &ActiveQueuePage::new(None, 1)?)
        .await?
        .unwrap();
    assert!(empty.queues.is_empty());
    assert_eq!(empty.next_after_ring_position, None);
    let beyond = repo
        .active_queues(
            &key("provider"),
            &ActiveQueuePage::new(Some(i64::MAX as u64), 100)?,
        )
        .await?
        .unwrap();
    assert!(beyond.queues.is_empty());
    assert_eq!(beyond.next_after_ring_position, None);
    let after: (i64, i32, i32, Option<i64>, i64) = sqlx::query_as("SELECT pending_count, in_flight, unstarted, ring_cursor, ring_turn FROM scheduler_partitions WHERE provider = 'provider'").fetch_one(&fixture.pool).await?;
    assert_eq!(before, after);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pages_observe_membership_changes_without_promising_a_cross_page_snapshot()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    let first = repo
        .active_queues(&key("provider"), &ActiveQueuePage::new(None, 1)?)
        .await?
        .unwrap();
    assert_eq!(names(&first), ["a"]);
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    admission.admit(&job("inactive", "provider")).await?;
    let mut tx = fixture.pool.begin().await?;
    // Simulate a terminal transition between pages, including its counters.
    sqlx::query("UPDATE scheduler_jobs SET state = 'cancelled' WHERE job_id = 'provider-b'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 0, head_sequence = NULL WHERE provider = 'provider' AND effective_user = 'b'").execute(&mut *tx).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count = pending_count - 1 WHERE provider = 'provider'").execute(&mut *tx).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count - 1")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    admission.admit(&job("new", "provider")).await?;
    let remaining = repo
        .active_queues(
            &key("provider"),
            &ActiveQueuePage::new(first.next_after_ring_position, 100)?,
        )
        .await?
        .unwrap();
    // Reactivation allocates a fresh position after the original page.
    assert_eq!(names(&remaining), ["c", "d", "inactive", "new"]);
    assert_eq!(remaining.next_after_ring_position, None);
    let fresh = repo
        .active_queues(&key("provider"), &ActiveQueuePage::new(None, 100)?)
        .await?
        .unwrap();
    assert_eq!(names(&fresh), ["a", "c", "d", "inactive", "new"]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn corrupt_lookahead_does_not_hide_a_valid_page_and_returned_corruption_is_sanitized()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'provider-b'")
        .execute(&fixture.pool)
        .await?;
    let first = repo
        .active_queues(&key("provider"), &ActiveQueuePage::new(None, 1)?)
        .await?
        .unwrap();
    assert_eq!(names(&first), ["a"]);
    assert!(first.next_after_ring_position.is_some());
    assert_eq!(
        repo.active_queues(
            &key("provider"),
            &ActiveQueuePage::new(first.next_after_ring_position, 1)?
        )
        .await,
        Err(InspectionError::InconsistentState)
    );
    sqlx::query("UPDATE scheduler_jobs SET user_sequence = 2 WHERE job_id = 'provider-b'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.active_queues(
            &key("provider"),
            &ActiveQueuePage::new(first.next_after_ring_position, 1)?
        )
        .await,
        Err(InspectionError::InconsistentState)
    );
    sqlx::query("DROP TABLE scheduler_jobs CASCADE")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repo.active_queues(&key("provider"), &ActiveQueuePage::new(None, 1)?)
            .await,
        Err(InspectionError::Unavailable)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn active_pages_do_not_lock_or_write_queue_rows() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    let mut tx = fixture.pool.begin().await?;
    sqlx::query("UPDATE scheduler_user_queues SET weight = 2 WHERE provider = 'provider' AND effective_user = 'a'").execute(&mut *tx).await?;
    let observed = tokio::time::timeout(
        Duration::from_secs(2),
        repo.active_queues(&key("provider"), &ActiveQueuePage::new(None, 1)?),
    )
    .await??
    .unwrap();
    assert_eq!(observed.queues[0].weight, Weight::new(1)?);
    tx.rollback().await?;
    let mut connections = Vec::new();
    for _ in 0..4 {
        let mut connection = fixture.pool.acquire().await?;
        sqlx::query("SET default_transaction_read_only = on")
            .execute(&mut *connection)
            .await?;
        connections.push(connection);
    }
    drop(connections);
    let read_only = repo
        .active_queues(&key("provider"), &ActiveQueuePage::new(None, 1)?)
        .await?
        .unwrap();
    assert_eq!(observed.queues, read_only.queues);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exact_filter_merges_ids_and_aliases_once_in_ring_order()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let repo = PostgresInspectionRepository::new(fixture.pool.clone());
    sqlx::query(
        "UPDATE scheduler_user_queues SET display_alias='b', held=true WHERE effective_user <> 'c'",
    )
    .execute(&fixture.pool)
    .await?;
    let filter = |after, query| -> Result<_, Box<dyn std::error::Error>> {
        Ok(ActiveQueuePage::new(after, 2)?.with_user_match(DisplayAlias::new(query)?))
    };
    let first = repo
        .active_queues(&key("provider"), &filter(None, "b")?)
        .await?
        .unwrap();
    assert_eq!(names(&first), ["a", "b"]);
    let next = repo
        .active_queues(
            &key("provider"),
            &filter(first.next_after_ring_position, "b")?,
        )
        .await?
        .unwrap();
    assert_eq!(names(&next), ["d"]);
    assert_eq!(next.next_after_ring_position, None);
    let missing = repo
        .active_queues(&key("provider"), &filter(None, "absent")?)
        .await?
        .unwrap();
    assert!(missing.queues.is_empty());
    sqlx::query("UPDATE scheduler_user_queues SET display_alias=NULL WHERE effective_user='b'")
        .execute(&fixture.pool)
        .await?;
    let mixed = repo
        .active_queues(&key("provider"), &filter(None, "b")?)
        .await?
        .unwrap();
    assert_eq!(names(&mixed), ["a", "b"]);
    Ok(())
}
