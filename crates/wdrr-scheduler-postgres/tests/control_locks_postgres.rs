//! Refusals must release writer locks before a subsequent operation begins.
mod support {
    pub mod postgres;
    pub mod queue_drift;
    pub mod release;
}

use std::{num::NonZeroU32, time::Duration};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn check_locks(
    f: &PostgresFixture,
    operation: impl AsyncFnOnce(sqlx::PgPool) -> Result,
) -> Result {
    let (pool, gate) = support::release::gated_pool(f).await?;
    let result = operation(pool.clone()).await;
    // All rows exist. Neither SQLx cleanup nor a second command should
    // have to wait for rollback on the previously used connection.
    let probe = sqlx::query(
        "SELECT 1 FROM scheduler_capacity CROSS JOIN scheduler_partitions
         CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_user_rates
         CROSS JOIN scheduler_jobs CROSS JOIN scheduler_audit_reporting_state
         FOR UPDATE NOWAIT",
    )
    .fetch_all(&f.pool)
    .await;
    gate.add_permits(2);
    pool.close().await;
    result?;
    assert_eq!(probe?.len(), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn unchanged_or_refused_controls_release_locks_before_returning() -> Result {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_user_queues SET head_sequence=1;
         INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us)
         VALUES ('provider','sample','tenant','provider','user',1)",
    )
    .execute(&f.pool)
    .await?;
    let key = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("provider")?,
    );
    let user = EffectiveUserId::new("user")?;
    let operator = ActorId::new("operator")?;
    let reason = ErrorCode::new("reconcile")?;
    let limit = ReconciliationLimit::new(2)?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresPartitionPauseRepository::new(pool)
                .set_paused(&PartitionPauseCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    paused: false,
                })
                .await?,
            PartitionPauseOutcome::AlreadyInRequestedState
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresPartitionDrainRepository::new(pool)
                .set_draining(&PartitionDrainCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    draining: false,
                })
                .await?,
            PartitionDrainOutcome::AlreadyInRequestedState
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert!(matches!(
            PostgresProviderConcurrencyRepository::new(pool)
                .set_concurrency(&ProviderConcurrencyCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    max_in_flight: NonZeroU32::MIN,
                })
                .await?,
            ProviderConcurrencyOutcome::BelowUnstartedCap { .. }
        ));
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert!(matches!(
            PostgresUnstartedCapacityRepository::new(pool)
                .set_unstarted_capacity(&UnstartedCapacityCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    max_unstarted: NonZeroU32::new(3).unwrap(),
                })
                .await?,
            UnstartedCapacityOutcome::AboveProviderConcurrency { .. }
        ));
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert!(matches!(
            PostgresProviderRateRepository::new(pool)
                .set_provider_rate(&ProviderRateCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    rate: ProviderRateLimit::new(Duration::from_micros(1))?,
                })
                .await?,
            ProviderRateOutcome::AlreadyInRequestedState(_)
        ));
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert!(matches!(
            PostgresUserRateRepository::new(pool)
                .set_user_rate(&UserRateCommand {
                    key: UserRateScope::ProviderOnly.key(&key, &user),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    rate: UserRateLimit::new(Duration::from_micros(1))?,
                })
                .await?,
            UserRateOutcome::AlreadyInRequestedState(_)
        ));
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresQueueWeightRepository::new(pool)
                .set_weight(&QueueWeightCommand {
                    partition: key.clone(),
                    effective_user: user.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    weight: Weight::new(1)?,
                })
                .await?,
            QueueWeightOutcome::AlreadyInRequestedState
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresQueueRepairRepository::new(pool)
                .repair_queue(&QueueRepairCommand {
                    partition: key.clone(),
                    effective_user: user.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    limit,
                })
                .await?,
            QueueRepairOutcome::AlreadyCorrect
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresHeadRepairRepository::new(pool)
                .repair_head(&HeadRepairCommand {
                    partition: key.clone(),
                    effective_user: user.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    limit: ReconciliationLimit::new(1)?,
                })
                .await?,
            HeadRepairOutcome::Incomplete
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresCounterRepairRepository::new(pool)
                .repair_partition_counters(&PartitionCounterRepairCommand {
                    partition: key.clone(),
                    actor: operator.clone(),
                    reason: reason.clone(),
                    limit,
                })
                .await?,
            CounterRepairOutcome::AlreadyCorrect
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresCounterRepairRepository::new(pool)
                .repair_global_capacity(&GlobalCapacityRepairCommand {
                    actor: operator.clone(),
                    reason: reason.clone(),
                    limit,
                })
                .await?,
            CounterRepairOutcome::AlreadyCorrect
        );
        Ok(())
    })
    .await?;
    check_locks(&f, async |pool| {
        assert!(matches!(
            PostgresRetryWakeRepository::new(pool)
                .wake_retry(&RetryWakeCommand {
                    job_id: JobId::new("job-1")?,
                    actor: operator.clone(),
                    reason: reason.clone(),
                    expected_transition_version: TransitionVersion::new(1)?,
                })
                .await?,
            RetryWakeOutcome::StaleVersion { .. }
        ));
        Ok(())
    })
    .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?,
        0
    );
    let reporting = AuditReportingCommand {
        identity: AuditExportIdentity {
            source: AuditSourceId::new("source")?,
            destination: AuditDestinationId::new("destination")?,
        },
        actor: operator,
        reason,
    };
    let repo = PostgresAuditReportingRepository::new(f.pool.clone());
    repo.configure(&reporting).await?;
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresAuditReportingRepository::new(pool)
                .configure(&reporting)
                .await?,
            AuditReportingOutcome::AlreadyConfigured
        );
        Ok(())
    })
    .await?;
    let limit = AuditBackfillLimit::new(10)?;
    assert!(repo.backfill(&reporting.identity, limit).await?.complete);
    check_locks(&f, async |pool| {
        assert_eq!(
            PostgresAuditReportingRepository::new(pool)
                .backfill(&reporting.identity, limit)
                .await?
                .examined,
            0
        );
        Ok(())
    })
    .await
}
