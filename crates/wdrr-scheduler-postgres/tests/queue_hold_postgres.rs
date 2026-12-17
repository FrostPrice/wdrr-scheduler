mod support {
    pub mod postgres;
    pub mod release;
}

use std::{num::NonZeroU16, time::Duration};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, CoordinatorId, CoordinatorRepository, EffectiveUserId, ErrorCode, NamespaceId,
    PartitionKey, ProviderId, QueueHoldCommand, QueueHoldOutcome, QueueHoldRepository,
    RingPreparationOutcome, RingPreparationRepository, TenantId,
};
use wdrr_scheduler_postgres::{
    PostgresCoordinatorRepository, PostgresQueueHoldRepository, PostgresRingPreparationRepository,
    migrate_postgres,
};

// Hold pool cleanup so a queued rollback cannot race the next dispatch.
async fn unchanged_hold(
    fixture: &PostgresFixture,
    command: &QueueHoldCommand,
    held: bool,
) -> Result<QueueHoldOutcome, Box<dyn std::error::Error>> {
    let (pool, cleanup) = support::release::gated_pool(fixture).await?;
    let outcome = PostgresQueueHoldRepository::new(pool.clone())
        .set_held(command, held)
        .await;
    let locks = sqlx::query(
        "SELECT 1 FROM scheduler_partitions p
         JOIN scheduler_user_queues q USING (namespace, tenant, provider)
         FOR UPDATE OF p, q NOWAIT",
    )
    .fetch_one(&fixture.pool)
    .await;
    cleanup.add_permits(1);
    pool.close().await;
    locks?;
    Ok(outcome?)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn hold_and_release_preserve_fifo_quota_and_audit_each_change()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = support::postgres::dispatch_limits();
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1000, 1, 1, 3, 3, \
         16, 10, 10, 1000, 2, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'user-a', 2, 1, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, \
         payload_bytes, state, expires_at) \
         VALUES ('job-a', 'sample', 'tenant', 'provider', 'user-a', 1, 'synthetic', 1, \
         'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;

    let partition = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("provider")?,
    );
    let command = QueueHoldCommand {
        partition: partition.clone(),
        effective_user: EffectiveUserId::new("user-a")?,
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("maintenance")?,
    };
    let holds = PostgresQueueHoldRepository::new(fixture.pool.clone());
    let missing = QueueHoldCommand {
        partition: partition.clone(),
        effective_user: EffectiveUserId::new("missing")?,
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("maintenance")?,
    };
    assert_eq!(
        unchanged_hold(&fixture, &missing, true).await?,
        QueueHoldOutcome::NotFound
    );
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let owner = CoordinatorId::new("coordinator")?;
    let fence = coordinator
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let budget = NonZeroU16::new(1).unwrap();

    assert_eq!(
        holds.set_held(&command, true).await?,
        QueueHoldOutcome::Changed
    );
    assert_eq!(
        unchanged_hold(&fixture, &command, true).await?,
        QueueHoldOutcome::AlreadyInRequestedState
    );
    assert_eq!(
        ring.prepare(&partition, &owner, fence, budget, timing)
            .await?,
        RingPreparationOutcome::NoActiveQueue
    );
    let state: (i64, Option<i64>, bool) = sqlx::query_as(
        "SELECT pending_count, head_sequence, held FROM scheduler_user_queues WHERE effective_user = 'user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, (1, Some(1), true));

    assert_eq!(
        holds.set_held(&command, false).await?,
        QueueHoldOutcome::Changed
    );
    assert_eq!(
        unchanged_hold(&fixture, &command, false).await?,
        QueueHoldOutcome::AlreadyInRequestedState
    );
    let mut outcome = RingPreparationOutcome::Continue;
    for _ in 0..3 {
        outcome = ring
            .prepare(&partition, &owner, fence, budget, timing)
            .await?;
        if !matches!(outcome, RingPreparationOutcome::Continue) {
            break;
        }
    }
    assert!(
        matches!(outcome, RingPreparationOutcome::Candidate(_)),
        "released queue did not become a candidate: {outcome:?}"
    );
    let audit: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT effective_user, actor, action, reason FROM scheduler_audit ORDER BY audit_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        audit,
        vec![
            (
                "user-a".into(),
                "operator".into(),
                "queue-held".into(),
                "maintenance".into()
            ),
            (
                "user-a".into(),
                "operator".into(),
                "queue-released".into(),
                "maintenance".into()
            ),
        ]
    );
    Ok(())
}
