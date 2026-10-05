#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;

use std::{num::NonZeroU16, time::Duration};

use postgres::PostgresFixture;
use wdrr_scheduler_core::{
    CoordinatorId, ExecutionTiming, HandoffLimits, LeaseToken, NamespaceId, PartitionKey,
    ProviderId, ProviderLimits, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresClaimRepository, PostgresCoordinatorRepository, PostgresRingPreparationRepository,
    migrate_postgres,
};
use wdrr_scheduler_runtime::{DispatchOutcome, PartitionDispatch};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn bounded_dispatch_continues_then_claims_under_one_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1000, 1, 1, 2, 2, \
         16, 10, 10, 1000, 1, 1)",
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
         1, 'synthetic', 2, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;

    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claim = PostgresClaimRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator-a")?;
    let other = CoordinatorId::new("coordinator-b")?;
    let worker = WorkerId::new("worker-a")?;
    let token = LeaseToken::new("lease-a")?;
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_millis(1), 1)?,
        timing,
    )?;
    let dispatch = PartitionDispatch {
        coordinator: &coordinator,
        ring: &ring,
        claim: &claim,
        partition: &partition,
        owner: &owner,
        coordinator_lease: Duration::from_secs(30),
        visit_budget: NonZeroU16::new(1).unwrap(),
        timing,
        handoff,
    };

    assert_eq!(
        dispatch.dispatch_once(&worker, &token).await?,
        DispatchOutcome::Continue
    );
    let deficit: i64 = sqlx::query_scalar("SELECT deficit FROM scheduler_user_queues")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(deficit, 1);
    assert_eq!(
        PartitionDispatch {
            owner: &other,
            ..dispatch
        }
        .dispatch_once(&worker, &token)
        .await?,
        DispatchOutcome::CoordinatorUnavailable
    );
    let DispatchOutcome::Claimed(claimed) = dispatch.dispatch_once(&worker, &token).await? else {
        panic!("expected a claim after the second funded visit")
    };
    assert_eq!(claimed.job.id.as_str(), "job");
    assert_eq!(claimed.lease_token, token);
    assert_eq!(claimed.previous_attempts, 0);
    let state: (String, bool) = sqlx::query_as(
        "SELECT state, attempt_started_at IS NULL FROM scheduler_jobs WHERE job_id = 'job'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state.0, "leased");
    assert!(state.1);
    let counters: (i32, i32, bool) = sqlx::query_as(
        "SELECT in_flight, unstarted, provider_next_slot_at IS NULL FROM scheduler_partitions",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters.0, 1);
    assert_eq!(counters.1, 1);
    assert!(counters.2);
    Ok(())
}
