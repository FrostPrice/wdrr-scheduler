mod support {
    pub mod postgres;
}
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn command(version: u64) -> ScopedRetryWakeCommand {
    ScopedRetryWakeCommand {
        scope: JobInspectionScope {
            partition: PartitionKey::new(
                NamespaceId::new("sample").unwrap(),
                TenantId::new("tenant").unwrap(),
                ProviderId::new("provider").unwrap(),
            ),
            effective_user: EffectiveUserId::new("user").unwrap(),
            job_id: JobId::new("job").unwrap(),
        },
        expected_transition_version: TransitionVersion::new(version).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("provider-recovered").unwrap(),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (pending_count, max_pending) VALUES (1, 10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, pending_count, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 2, 2, 2, 16, 10, 10, 1, 1, 2, 2)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight, next_sequence, head_sequence, pending_count, deficit, visit_funded) VALUES ('sample', 'tenant', 'provider', 'user', 1, 2, 1, 1, 1, true)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, ready_at, expires_at, previous_attempts, transition_version) VALUES ('job', 'sample', 'tenant', 'provider', 'user', 1, 'request', 1, 'inline', 1, ''::bytea, 'retry_wait', clock_timestamp() + interval '1 hour', clock_timestamp() + interval '2 hours', 1, 1)").execute(&fixture.pool).await?;
    Ok(())
}
async fn ready(fixture: &PostgresFixture) -> Result<chrono::DateTime<chrono::Utc>, sqlx::Error> {
    sqlx::query_scalar("SELECT ready_at FROM scheduler_jobs WHERE job_id = 'job'")
        .fetch_one(&fixture.pool)
        .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wrong_scope_never_discovers_version_or_waits_for_the_owner_partition()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let original = ready(&f).await?;
    let r = PostgresRetryWakeRepository::new(f.pool.clone());
    let mut wrong = vec![];
    let mut c = command(999);
    c.scope.partition.namespace = NamespaceId::new("other")?;
    wrong.push(c);
    let mut c = command(999);
    c.scope.partition.tenant = TenantId::new("other")?;
    wrong.push(c);
    let mut c = command(999);
    c.scope.partition.provider = ProviderId::new("other")?;
    wrong.push(c);
    let mut c = command(999);
    c.scope.effective_user = EffectiveUserId::new("other")?;
    wrong.push(c);
    let mut c = command(999);
    c.scope.job_id = JobId::new("missing")?;
    wrong.push(c);
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    for c in wrong {
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), r.wake_scoped_retry(&c))
                .await??,
            RetryWakeOutcome::NotFound
        );
    }
    writer.rollback().await?;
    assert_eq!(ready(&f).await?, original);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scoped_and_legacy_writers_share_one_audited_idempotent_transition()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    sqlx::query("UPDATE scheduler_partitions SET mode='paused';")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET held=true")
        .execute(&f.pool)
        .await?;
    let previous = ready(&f).await?;
    let r = PostgresRetryWakeRepository::new(f.pool.clone());
    let c = command(1);
    let legacy = RetryWakeCommand {
        job_id: c.scope.job_id.clone(),
        expected_transition_version: c.expected_transition_version,
        actor: c.actor.clone(),
        reason: c.reason.clone(),
    };
    let (a, b) = tokio::join!(r.wake_scoped_retry(&c), r.wake_retry(&legacy));
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, RetryWakeOutcome::Woken { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, RetryWakeOutcome::AlreadyReady { .. }))
            .count(),
        1
    );
    let now = ready(&f).await?;
    assert!(now < previous);
    let audit:(String,String,String,i64)=sqlx::query_as("SELECT actor,job_id,effective_user,retry_wake_transition_version FROM scheduler_audit WHERE action='retry-woken'").fetch_one(&f.pool).await?;
    assert_eq!(audit, ("operator".into(), "job".into(), "user".into(), 1));
    let state:(String,i64,i32,i64,bool,String,bool,i64,i64,i64)=sqlx::query_as("SELECT j.state,j.transition_version,j.previous_attempts,q.deficit,q.visit_funded,p.mode,q.held,p.pending_count,(SELECT pending_count FROM scheduler_capacity),(SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs j CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_partitions p").fetch_one(&f.pool).await?;
    assert_eq!(
        state,
        (
            "retry_wait".into(),
            1,
            1,
            1,
            true,
            "paused".into(),
            true,
            1,
            1,
            0
        )
    );
    Ok(())
}
async fn wait_for_partition_lock(pool: &sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(std::time::Duration::from_secs(5),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND wait_event_type='Lock' AND query LIKE 'SELECT 1 FROM scheduler_partitions%')").fetch_one(pool).await?;
            if waiting {break Ok::<(),sqlx::Error>(());}
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await??;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scope_is_revalidated_after_waiting_for_the_normal_writer_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let previous = ready(&f).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,weight) VALUES ('sample','tenant','provider','other',1)").execute(&f.pool).await?;
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let r = PostgresRetryWakeRepository::new(f.pool.clone());
    let waking = tokio::spawn(async move { r.wake_scoped_retry(&command(1)).await });
    wait_for_partition_lock(&f.pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET effective_user='other',transition_version=2")
        .execute(&mut *writer)
        .await?;
    writer.commit().await?;
    assert_eq!(waking.await??, RetryWakeOutcome::NotFound);
    assert_eq!(ready(&f).await?, previous);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn current_scope_still_refuses_a_changed_cycle_and_rolls_back_failed_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let previous = ready(&f).await?;
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let r = PostgresRetryWakeRepository::new(f.pool.clone());
    let waking = tokio::spawn(async move { r.wake_scoped_retry(&command(1)).await });
    wait_for_partition_lock(&f.pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET transition_version=2")
        .execute(&mut *writer)
        .await?;
    writer.commit().await?;
    assert_eq!(
        waking.await??,
        RetryWakeOutcome::StaleVersion { current: 2 }
    );
    sqlx::query("CREATE FUNCTION reject_scoped_wake_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic audit rejection'; END $$").execute(&f.pool).await?;
    sqlx::query("CREATE TRIGGER reject_scoped_wake_audit BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION reject_scoped_wake_audit()").execute(&f.pool).await?;
    let r = PostgresRetryWakeRepository::new(f.pool.clone());
    assert_eq!(
        r.wake_scoped_retry(&command(2)).await,
        Err(RetryWakeError::Unavailable)
    );
    assert_eq!(ready(&f).await?, previous);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audits, 0);
    f.pool.close().await;
    assert_eq!(
        r.wake_scoped_retry(&command(2)).await,
        Err(RetryWakeError::Unavailable)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scope_disappearing_during_the_lock_wait_is_not_found()
-> Result<(), Box<dyn std::error::Error>> {
    // Synthetic removal probes the read-discovery race; no deletion API is added.
    for remove_partition in [false, true] {
        let f = PostgresFixture::start().await?;
        seed(&f).await?;
        let mut writer = f.pool.begin().await?;
        sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
            .fetch_one(&mut *writer)
            .await?;
        let r = PostgresRetryWakeRepository::new(f.pool.clone());
        let waking = tokio::spawn(async move { r.wake_scoped_retry(&command(1)).await });
        wait_for_partition_lock(&f.pool).await?;
        sqlx::query("DELETE FROM scheduler_jobs")
            .execute(&mut *writer)
            .await?;
        sqlx::query("DELETE FROM scheduler_user_queues")
            .execute(&mut *writer)
            .await?;
        if remove_partition {
            sqlx::query("DELETE FROM scheduler_partitions")
                .execute(&mut *writer)
                .await?;
        }
        writer.commit().await?;
        assert_eq!(waking.await??, RetryWakeOutcome::NotFound);
        let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(audits, 0);
    }
    Ok(())
}
