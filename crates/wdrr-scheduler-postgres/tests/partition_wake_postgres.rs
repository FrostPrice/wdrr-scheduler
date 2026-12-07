mod support {
    pub mod postgres;
}
use std::time::{Duration, SystemTime};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    EligibilityLimit, InspectionError, NamespaceId, PartitionKey,
    PartitionWakeInspectionRepository, ProviderId, TenantId,
};
use wdrr_scheduler_postgres::{PostgresInspectionRepository, migrate_postgres};
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 1)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 2, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')").execute(&fixture.pool).await?;
    Ok(())
}

async fn other(f: &PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count) VALUES ('sample','tenant','provider','other',2,1,1,1)").execute(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at) VALUES ('other-job','sample','tenant','provider','other',1,'other-request',1,'inline',1,''::bytea,clock_timestamp()+interval '1 hour')").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count=2")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=2")
        .execute(&f.pool)
        .await?;
    Ok(())
}
async fn stored(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('partitions',(SELECT jsonb_agg(p) FROM scheduler_partitions p),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY scope,effective_user) FROM scheduler_user_rates r),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await
}
fn limit(n: u16) -> EligibilityLimit {
    EligibilityLimit::new(n).unwrap()
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn complete_hint_combines_all_time_gates_then_selects_earliest_head_in_every_scope()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    other(&f).await?;
    let repo = PostgresInspectionRepository::new(f.pool.clone());
    let base: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT clock_timestamp()+interval '10 minutes'")
            .fetch_one(&f.pool)
            .await?;
    // Read-only fixture input: a delayed retry head competes with pending work.
    sqlx::query(
        "UPDATE scheduler_jobs SET state='retry_wait',previous_attempts=1 WHERE job_id='job'",
    )
    .execute(&f.pool)
    .await?;
    let second = base + chrono::Duration::minutes(2);
    let third = base + chrono::Duration::minutes(3);
    let fourth = base + chrono::Duration::minutes(4);
    sqlx::query("UPDATE scheduler_jobs SET ready_at=$1")
        .bind(base)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at=$1 WHERE effective_user='other'")
        .bind(fourth)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at=$1")
        .bind(second)
        .execute(&f.pool)
        .await?;
    for (scope, tenant, provider) in [
        ("provider", "tenant", "provider"),
        ("tenant", "tenant", ""),
        ("namespace", "", ""),
    ] {
        sqlx::query("UPDATE scheduler_partitions SET user_rate_scope=$1")
            .bind(scope)
            .execute(&f.pool)
            .await?;
        sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES($1,'sample',$2,$3,'user',1,$4)").bind(scope).bind(tenant).bind(provider).bind(third).execute(&f.pool).await?;
        let before = stored(&f).await?;
        let hint = repo.partition_wake_hint(&key(), limit(2)).await?.unwrap();
        assert_eq!(hint.sampled_count, 2);
        assert!(hint.complete);
        assert_eq!(hint.next_timed_opportunity_at, Some(third.into()));
        assert!(hint.observed_at < SystemTime::from(base));
        assert_eq!(stored(&f).await?, before);
    }
    // A later explicit policy version supersedes the initial partition interval.
    sqlx::query("UPDATE scheduler_user_rates SET start_interval_us=2,policy_version=2 WHERE scope='namespace'").execute(&f.pool).await?;
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(2))
            .await?
            .unwrap()
            .next_timed_opportunity_at,
        Some(third.into())
    );
    sqlx::query("UPDATE scheduler_user_rates SET policy_version=1 WHERE scope='namespace'")
        .execute(&f.pool)
        .await?;
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(2))
            .await?
            .unwrap()
            .next_timed_opportunity_at,
        Some(fourth.into())
    );
    sqlx::query("UPDATE scheduler_user_rates SET start_interval_us=1 WHERE scope='namespace'")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET expires_at=$1 WHERE effective_user='user'")
        .bind(third)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(2))
            .await?
            .unwrap()
            .next_timed_opportunity_at,
        Some(fourth.into())
    );
    sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()-interval '1 minute' WHERE effective_user='other'").execute(&f.pool).await?;
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(2))
            .await?
            .unwrap()
            .next_timed_opportunity_at,
        Some(second.into())
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn non_timed_gates_and_expired_lease_metadata_never_predict_release()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let repo = PostgresInspectionRepository::new(f.pool.clone());
    let due = repo.partition_wake_hint(&key(), limit(1)).await?.unwrap();
    assert_eq!(due.next_timed_opportunity_at, Some(due.observed_at));
    for (block, restore) in [
        (
            "UPDATE scheduler_user_queues SET held=true",
            "UPDATE scheduler_user_queues SET held=false",
        ),
        (
            "UPDATE scheduler_partitions SET mode='paused'",
            "UPDATE scheduler_partitions SET mode='active'",
        ),
        (
            "UPDATE scheduler_partitions SET in_flight=2",
            "UPDATE scheduler_partitions SET in_flight=0",
        ),
        (
            "UPDATE scheduler_partitions SET in_flight=2,unstarted=2",
            "UPDATE scheduler_partitions SET in_flight=0,unstarted=0",
        ),
        (
            "UPDATE scheduler_jobs SET cancellation_requested=true",
            "UPDATE scheduler_jobs SET cancellation_requested=false",
        ),
        (
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'",
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '1 hour'",
        ),
    ] {
        sqlx::query(block).execute(&f.pool).await?;
        let before = stored(&f).await?;
        assert_eq!(
            repo.partition_wake_hint(&key(), limit(1))
                .await?
                .unwrap()
                .next_timed_opportunity_at,
            None
        );
        assert_eq!(stored(&f).await?, before);
        sqlx::query(restore).execute(&f.pool).await?;
    }
    sqlx::query("UPDATE scheduler_partitions SET mode='draining'")
        .execute(&f.pool)
        .await?;
    let due = repo.partition_wake_hint(&key(), limit(1)).await?.unwrap();
    assert_eq!(due.next_timed_opportunity_at, Some(due.observed_at));
    // Fixture-only lease metadata is diagnostic input, never start authority.
    sqlx::query("UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='token',claimed_at=clock_timestamp()-interval '3 minutes',handoff_expires_at=clock_timestamp()-interval '2 minutes',lease_expires_at=clock_timestamp()-interval '1 minute'").execute(&f.pool).await?;
    let before = stored(&f).await?;
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(1))
            .await?
            .unwrap()
            .next_timed_opportunity_at,
        None
    );
    assert_eq!(stored(&f).await?, before);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn incomplete_prefix_has_no_time_and_corrupt_lookahead_is_never_decoded()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    other(&f).await?;
    let repo = PostgresInspectionRepository::new(f.pool.clone());
    sqlx::query("UPDATE scheduler_user_queues SET head_sequence=99,next_sequence=100 WHERE effective_user='other'")
        .execute(&f.pool)
        .await?;
    let before = stored(&f).await?;
    let partial = repo.partition_wake_hint(&key(), limit(1)).await?.unwrap();
    assert_eq!(partial.sampled_count, 1);
    assert!(!partial.complete);
    assert_eq!(partial.next_timed_opportunity_at, None);
    assert_eq!(
        repo.partition_wake_hint(&key(), limit(2)).await,
        Err(InspectionError::InconsistentState)
    );
    assert_eq!(stored(&f).await?, before);
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=0,head_sequence=NULL")
        .execute(&f.pool)
        .await?;
    let empty = repo.partition_wake_hint(&key(), limit(1)).await?.unwrap();
    assert!(empty.complete);
    assert_eq!(empty.sampled_count, 0);
    assert_eq!(empty.next_timed_opportunity_at, None);
    let mut missing = key();
    missing.provider = ProviderId::new("missing")?;
    assert_eq!(repo.partition_wake_hint(&missing, limit(1)).await?, None);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn read_only_pool_observes_without_waiting_for_writer_row_locks()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|c, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(c)
                    .await?;
                Ok(())
            })
        })
        .connect_with(f.pool.connect_options().as_ref().clone())
        .await?;
    let repo = PostgresInspectionRepository::new(pool.clone());
    let before = stored(&f).await?;
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .execute(&mut *writer)
        .await?;
    sqlx::query("SELECT 1 FROM scheduler_user_queues FOR UPDATE")
        .execute(&mut *writer)
        .await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs FOR UPDATE")
        .execute(&mut *writer)
        .await?;
    let hint = tokio::time::timeout(
        Duration::from_secs(2),
        repo.partition_wake_hint(&key(), limit(1)),
    )
    .await??
    .unwrap();
    assert!(hint.complete);
    assert_eq!(hint.next_timed_opportunity_at, Some(hint.observed_at));
    writer.rollback().await?;
    assert_eq!(stored(&f).await?, before);
    pool.close().await;
    Ok(())
}
