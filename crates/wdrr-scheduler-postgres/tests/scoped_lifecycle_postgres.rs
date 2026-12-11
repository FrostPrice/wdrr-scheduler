mod support {
    pub mod postgres;
    pub mod scoped_job;
}
use support::{postgres::PostgresFixture, scoped_job::seed};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
fn scope() -> JobInspectionScope {
    JobInspectionScope {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        job_id: JobId::new("job").unwrap(),
    }
}
fn event() -> CompletionEvent {
    CompletionEvent {
        event_type: EventType::new("job.terminal").unwrap(),
        payload_version: std::num::NonZeroU16::new(1).unwrap(),
        body: vec![1],
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn every_scope_predicate_prevents_discovery_and_waiting_on_global_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let mut wrong = vec![];
    let mut s = scope();
    s.partition.namespace = NamespaceId::new("other")?;
    wrong.push(s);
    let mut s = scope();
    s.partition.tenant = TenantId::new("other")?;
    wrong.push(s);
    let mut s = scope();
    s.partition.provider = ProviderId::new("other")?;
    wrong.push(s);
    let mut s = scope();
    s.effective_user = EffectiveUserId::new("other")?;
    wrong.push(s);
    let mut s = scope();
    s.job_id = JobId::new("missing")?;
    wrong.push(s);
    let mut tx = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    let cancel = PostgresCancellationRepository::new(f.pool.clone());
    let expiry = PostgresExpiryRepository::new(f.pool.clone());
    let event = event();
    let limits = OutboxLimits::new(64)?;
    for scope in wrong {
        let actor = ActorId::new("operator")?;
        let reason = ErrorCode::new("test")?;
        let c = ScopedCancellationCommand {
            scope: scope.clone(),
            actor: actor.clone(),
            reason: reason.clone(),
        };
        let e = ScopedJobExpiryCommand {
            scope,
            actor,
            reason,
        };
        assert_eq!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                cancel.cancel_scoped(&c, &event, limits)
            )
            .await??,
            CancellationOutcome::NotFound
        );
        assert_eq!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                expiry.expire_job_scoped(&e, &event, limits)
            )
            .await??,
            JobExpiryOutcome::NotFound
        );
    }
    tx.rollback().await?;
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT pending_count,(SELECT count(*) FROM scheduler_audit),(SELECT count(*) FROM scheduler_outbox) FROM scheduler_capacity").fetch_one(&f.pool).await?;
    assert_eq!(counts, (1, 0, 0));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scoped_and_legacy_terminal_commands_serialize_to_one_event_and_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for scoped_cancel in [false, true] {
        let f = PostgresFixture::start().await?;
        seed(&f).await?;
        sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'")
            .execute(&f.pool)
            .await?;
        let cancel = PostgresCancellationRepository::new(f.pool.clone());
        let expiry = PostgresExpiryRepository::new(f.pool.clone());
        let c = ScopedCancellationCommand {
            scope: scope(),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("test")?,
        };
        let e = ScopedJobExpiryCommand {
            scope: scope(),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("test")?,
        };
        let event = event();
        let limits = OutboxLimits::new(64)?;
        let (a, b) = if scoped_cancel {
            let legacy = JobExpiryCommand {
                job_id: e.scope.job_id.clone(),
                actor: e.actor.clone(),
                reason: e.reason.clone(),
            };
            tokio::join!(
                cancel.cancel_scoped(&c, &event, limits),
                expiry.expire_job(&legacy, &event, limits)
            )
        } else {
            let legacy = CancellationCommand {
                job_id: c.scope.job_id.clone(),
                actor: c.actor.clone(),
                reason: c.reason.clone(),
            };
            tokio::join!(
                cancel.cancel(&legacy, &event, limits),
                expiry.expire_job_scoped(&e, &event, limits)
            )
        };
        assert!(matches!(
            (a?, b?),
            (
                CancellationOutcome::Cancelled { .. },
                JobExpiryOutcome::AlreadyTerminal
            ) | (
                CancellationOutcome::AlreadyTerminal,
                JobExpiryOutcome::Expired(_)
            )
        ));
        let counts:(i64,i64,i64,i64)=sqlx::query_as("SELECT pending_count,(SELECT count(*) FROM scheduler_audit),(SELECT count(*) FROM scheduler_outbox),(SELECT transition_version FROM scheduler_jobs) FROM scheduler_capacity").fetch_one(&f.pool).await?;
        assert_eq!(counts, (0, 1, 1, 2));
    }
    Ok(())
}
