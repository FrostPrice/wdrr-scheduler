mod support {
    pub mod postgres;
    pub mod queue_drift;
    pub mod release;
}

use std::num::NonZeroU16;
use std::time::Duration;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    CoordinatorId, CoordinatorRepository, NamespaceId, PartitionKey, ProviderId,
    RingPreparationError, RingPreparationOutcome, RingPreparationRepository, SchedulerFence,
    TenantId,
};
use wdrr_scheduler_postgres::{
    PostgresCoordinatorRepository, PostgresRingPreparationRepository, migrate_postgres,
};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

async fn seed_partition(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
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
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn fenced_ring_preparation_persists_bounded_visits_and_skips_blocked_heads()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = support::postgres::dispatch_limits();
    let fixture = PostgresFixture::start().await?;
    seed_partition(&fixture).await?;
    for (user, cost, state) in [
        ("a", 3, "pending"),
        ("b", 1, "retry_wait"),
        ("c", 1, "pending"),
    ] {
        sqlx::query(
            "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
             next_sequence, head_sequence, weight, pending_count) \
             VALUES ('sample', 'tenant', 'provider', $1, 2, 1, 1, 1)",
        )
        .bind(user)
        .execute(&fixture.pool)
        .await?;
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, \
             payload_bytes, state, expires_at) \
             VALUES ($1, 'sample', 'tenant', 'provider', $2, 1, 'synthetic', $3, \
             'inline', 1, ''::bytea, $4, clock_timestamp() + interval '1 hour')",
        )
        .bind(format!("job-{user}"))
        .bind(user)
        .bind(cost)
        .bind(state)
        .execute(&fixture.pool)
        .await?;
    }
    // A retry is blocked by its future readiness time, not by its state alone.
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() + interval '1 hour' WHERE state = 'retry_wait'")
        .execute(&fixture.pool).await?;
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator-a")?;
    let other = CoordinatorId::new("coordinator-b")?;
    let fence = SchedulerFence::new(1)?;
    let one = NonZeroU16::new(1).unwrap();
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::StaleCoordinator
    );
    assert_eq!(
        coordinator
            .acquire(&partition, &owner, Duration::from_secs(30))
            .await?
            .unwrap()
            .fence,
        fence
    );

    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::Continue
    );
    let a: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(a, (1, false));
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::Continue
    );
    let b: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'b'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(b, (0, false));
    let candidate = ring.prepare(&partition, &owner, fence, one, timing).await?;
    let RingPreparationOutcome::Candidate(head) = candidate else {
        panic!("expected c")
    };
    assert_eq!(head.effective_user.as_str(), "c");
    assert_eq!(head.job_id.as_str(), "job-c");
    assert!(matches!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::Candidate(_)
    ));
    let c: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'c'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(c, (1, true));

    // A held cursor is skipped and its funded phase is cleared; no extra
    // quantum is awarded to a temporarily blocked user.
    sqlx::query("UPDATE scheduler_user_queues SET held = true WHERE effective_user = 'c'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::Continue
    );
    let c: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'c'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(c, (1, false));
    let a: i64 =
        sqlx::query_scalar("SELECT deficit FROM scheduler_user_queues WHERE effective_user = 'a'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(a, 2);

    // Another transaction holding the partition row makes this pass return
    // promptly without changing its cursor or queue credit.
    let mut lock = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions WHERE provider = 'provider' FOR UPDATE")
        .fetch_one(&mut *lock)
        .await?;
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::PartitionUnavailable
    );
    lock.rollback().await?;

    sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() - interval '1 second'")
        .execute(&fixture.pool).await?;
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::StaleCoordinator
    );
    let next = coordinator
        .acquire(&partition, &other, Duration::from_secs(30))
        .await?
        .unwrap();
    assert_eq!(next.fence, SchedulerFence::new(2)?);
    assert_eq!(
        ring.prepare(&partition, &owner, fence, one, timing).await?,
        RingPreparationOutcome::StaleCoordinator
    );
    assert_eq!(
        ring.prepare(&partition, &other, next.fence, one, timing)
            .await?,
        RingPreparationOutcome::Continue
    );

    sqlx::query("UPDATE scheduler_user_queues SET held = true WHERE effective_user IN ('a', 'b')")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        ring.prepare(&partition, &other, next.fence, one, timing)
            .await?,
        RingPreparationOutcome::NoActiveQueue
    );
    let cursor: Option<i64> = sqlx::query_scalar("SELECT ring_cursor FROM scheduler_partitions")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(cursor, None);

    // Broken head metadata aborts the transaction without persisting credit.
    sqlx::query("UPDATE scheduler_user_queues SET held = false, head_sequence = 2, next_sequence = 3 WHERE effective_user = 'a'")
        .execute(&fixture.pool).await?;
    assert_eq!(
        ring.prepare(&partition, &other, next.fence, one, timing)
            .await,
        Err(RingPreparationError::InconsistentState)
    );
    let cursor: Option<i64> = sqlx::query_scalar("SELECT ring_cursor FROM scheduler_partitions")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(cursor, None);

    // A shared user-rate deadline blocks credit during preparation. When the
    // slot becomes due, the same head becomes a provisional candidate.
    sqlx::query("UPDATE scheduler_user_queues SET held = true WHERE effective_user = 'a'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET held = false WHERE effective_user = 'b'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-b'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, \
         start_interval_us, next_allowed_at) VALUES \
         ('provider', 'sample', 'tenant', 'provider', 'b', 1000, \
          clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        ring.prepare(&partition, &other, next.fence, one, timing)
            .await?,
        RingPreparationOutcome::Continue
    );
    let b: i64 =
        sqlx::query_scalar("SELECT deficit FROM scheduler_user_queues WHERE effective_user = 'b'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(b, 0);
    sqlx::query(
        "UPDATE scheduler_user_rates SET next_allowed_at = clock_timestamp() - interval '1 second'",
    )
    .execute(&fixture.pool)
    .await?;
    let candidate = ring
        .prepare(&partition, &other, next.fence, one, timing)
        .await?;
    let RingPreparationOutcome::Candidate(head) = candidate else {
        panic!("expected b")
    };
    assert_eq!(head.job_id.as_str(), "job-b");

    // Make the next visit change credit so it reaches the delayed write.
    sqlx::query("UPDATE scheduler_user_queues SET visit_funded=false WHERE effective_user='b'")
        .execute(&fixture.pool)
        .await?;
    // Force the coordinator lease to expire after the queue update begins.
    // The final fenced partition write must roll that credit update back.
    sqlx::raw_sql(
        "CREATE FUNCTION delay_queue_update() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$; \
         CREATE TRIGGER delay_queue_update BEFORE UPDATE ON scheduler_user_queues \
         FOR EACH ROW EXECUTE FUNCTION delay_queue_update();",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_expires_at = \
         clock_timestamp() + interval '500 milliseconds'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        ring.prepare(&partition, &other, next.fence, one, timing)
            .await?,
        RingPreparationOutcome::StaleCoordinator
    );
    let b: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'b'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(b, (1, false));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn rejected_preparation_releases_partition_lock_before_returning()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = support::postgres::dispatch_limits();
    let fixture = PostgresFixture::start().await?;
    seed_partition(&fixture).await?;
    let partition = key();
    let owner = CoordinatorId::new("current-coordinator")?;
    let stale = CoordinatorId::new("stale-coordinator")?;
    for case in ["owner", "fence", "expiry", "paused", "mid-walk"] {
        sqlx::query("UPDATE scheduler_partitions SET mode=$1,coordinator_owner='current-coordinator',coordinator_fence=2,coordinator_expires_at=clock_timestamp()+interval '1 hour'")
            .bind(if case == "paused" {"paused"} else {"active"}).execute(&fixture.pool).await?;
        if case == "expiry" {
            sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()-interval '1 second'").execute(&fixture.pool).await?;
        }
        if case == "mid-walk" {
            // Expire the fence from the credit write so the initial check passes.
            sqlx::raw_sql("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count)
                VALUES ('sample','tenant','provider','user',2,1,1,1);
                INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at)
                VALUES ('job','sample','tenant','provider','user',1,'synthetic',1,'inline',1,''::bytea,clock_timestamp()+interval '1 hour');
                CREATE FUNCTION expire_fence() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp(); RETURN NEW; END $$;
                CREATE TRIGGER expire_fence AFTER UPDATE ON scheduler_user_queues FOR EACH ROW EXECUTE FUNCTION expire_fence();")
                .execute(&fixture.pool).await?;
        }
        let (pool, cleanup) = support::release::gated_pool(&fixture).await?;
        let ring = PostgresRingPreparationRepository::new(pool.clone());
        let outcome = ring
            .prepare(
                &partition,
                if case == "owner" { &stale } else { &owner },
                SchedulerFence::new(if case == "fence" { 1 } else { 2 })?,
                NonZeroU16::new(1).unwrap(),
                timing,
            )
            .await?;
        let expected = if case == "paused" {
            RingPreparationOutcome::PartitionUnavailable
        } else {
            RingPreparationOutcome::StaleCoordinator
        };
        // This independent connection must acquire immediately even while pool
        // release is paused. No sleeps, retries, or relaxed outcome assertions.
        let probe = sqlx::query(
            "SELECT 1 FROM scheduler_partitions WHERE provider='provider' FOR UPDATE NOWAIT",
        )
        .fetch_one(&fixture.pool)
        .await;
        let queue_probe = sqlx::query_scalar::<_, i64>(
            "SELECT deficit FROM scheduler_user_queues FOR UPDATE NOWAIT",
        )
        .fetch_optional(&fixture.pool)
        .await;
        cleanup.add_permits(1);
        pool.close().await;
        assert_eq!(outcome, expected, "{case}");
        if case == "mid-walk" {
            assert_eq!(queue_probe?, Some(0));
        }
        assert!(
            probe.is_ok(),
            "{case} returned before releasing its partition lock: {probe:?}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn lock_wait_consuming_the_claim_window_cannot_fund_a_visit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed_partition(&f).await?;
    sqlx::raw_sql(
        "INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count)
         VALUES ('sample','tenant','provider','user',2,1,1,1);
         INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at)
         VALUES ('job','sample','tenant','provider','user',1,'synthetic',1,'inline',1,''::bytea,clock_timestamp()+interval '1 hour');",
    ).execute(&f.pool).await?;
    let timing = support::postgres::dispatch_limits();
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    for (state, lock) in [
        ("pending", "SELECT 1 FROM scheduler_user_queues FOR UPDATE"),
        ("retry_wait", "SELECT 1 FROM scheduler_jobs FOR UPDATE"),
    ] {
        let cutoff: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
            "UPDATE scheduler_jobs SET state=$1, expires_at=clock_timestamp()+interval '1 second' \
             + $2::bigint*interval '1 microsecond' RETURNING expires_at-$2::bigint*interval '1 microsecond'",
        ).bind(state).bind(timing.required_us()).fetch_one(&f.pool).await?;
        let mut blocker = f.pool.begin().await?;
        sqlx::query(lock).fetch_one(&mut *blocker).await?;
        let ring = PostgresRingPreparationRepository::new(f.pool.clone());
        let owner = owner.clone();
        let task = tokio::spawn(async move {
            ring.prepare(&key(), &owner, fence, NonZeroU16::MIN, timing)
                .await
        });
        support::postgres::wait_for_lock_waiter(&mut blocker).await?;
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT clock_timestamp() < $1")
                .bind(cutoff)
                .fetch_one(&mut *blocker)
                .await?
        );
        sqlx::query("SELECT pg_sleep_until($1)")
            .bind(cutoff)
            .execute(&mut *blocker)
            .await?;
        blocker.commit().await?;
        assert_eq!(task.await??, RingPreparationOutcome::Continue);
        let credit: (i64, bool) =
            sqlx::query_as("SELECT deficit, visit_funded FROM scheduler_user_queues")
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(credit, (0, false));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn new_tenant_slot_blocks_a_retry_that_becomes_ready_behind_a_lock()
-> Result<(), Box<dyn std::error::Error>> {
    shared_slot_taken_before_retry_readiness("tenant", "tenant", false, "read committed").await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn updated_namespace_slot_blocks_a_retry_under_repeatable_read_defaults()
-> Result<(), Box<dyn std::error::Error>> {
    shared_slot_taken_before_retry_readiness("namespace", "", true, "repeatable read").await
}

async fn shared_slot_taken_before_retry_readiness(
    scope: &str,
    tenant: &str,
    existing: bool,
    isolation: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed_partition(&f).await?;
    sqlx::query("UPDATE scheduler_partitions SET user_rate_scope=$1")
        .bind(scope)
        .execute(&f.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count)
         VALUES ('sample','tenant','provider','user',2,1,1,1)",
    ).execute(&f.pool).await?;
    if existing {
        sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us)
            VALUES ($1,'sample',$2,'','user',1000)").bind(scope).bind(tenant).execute(&f.pool).await?;
    }
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    sqlx::query("SELECT set_config('default_transaction_isolation',$1,false)")
        .bind(isolation)
        .execute(&pool)
        .await?;
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let ready: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,
         cost,payload_kind,payload_version,payload_bytes,expires_at,state,ready_at)
         VALUES ('job','sample','tenant','provider','user',1,'synthetic',1,'inline',1,''::bytea,
         clock_timestamp()+interval '1 hour','retry_wait',clock_timestamp()+interval '1 second') RETURNING ready_at",
    ).fetch_one(&f.pool).await?;
    let mut blocker = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await?;
    let ring = PostgresRingPreparationRepository::new(pool.clone());
    let task = tokio::spawn(async move {
        ring.prepare(
            &key(),
            &owner,
            fence,
            NonZeroU16::MIN,
            support::postgres::dispatch_limits(),
        )
        .await
    });
    support::postgres::wait_for_lock_waiter(&mut blocker).await?;
    // Commit a peer's first or subsequent slot while the head is still unavailable.
    sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at)
        VALUES ($1,'sample',$2,'','user',1000,clock_timestamp()+interval '1 hour')
        ON CONFLICT (scope,namespace,tenant,provider,effective_user)
        DO UPDATE SET next_allowed_at=EXCLUDED.next_allowed_at")
        .bind(scope).bind(tenant).execute(&f.pool).await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT clock_timestamp() < $1")
            .bind(ready)
            .fetch_one(&mut *blocker)
            .await?
    );
    sqlx::query("SELECT pg_sleep_until($1)")
        .bind(ready)
        .execute(&mut *blocker)
        .await?;
    blocker.commit().await?;
    assert_eq!(task.await??, RingPreparationOutcome::Continue);
    let credit: (i64, bool, String) = sqlx::query_as(
        "SELECT deficit,visit_funded,current_setting('transaction_isolation') FROM scheduler_user_queues",
    ).fetch_one(&pool).await?;
    assert_eq!(credit, (0, false, isolation.into()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn renewal_lock_on_a_rate_blocked_lease_does_not_block_the_next_user()
-> Result<(), Box<dyn std::error::Error>> {
    prepare_past_renewal_lock(true).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn job_lock_on_a_rate_blocked_retry_does_not_block_the_next_user()
-> Result<(), Box<dyn std::error::Error>> {
    prepare_past_renewal_lock(false).await
}

async fn prepare_past_renewal_lock(leased: bool) -> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed_partition(&f).await?;
    sqlx::raw_sql(
        "INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,
             next_sequence,head_sequence,weight,pending_count,deficit,visit_funded)
         VALUES ('sample','tenant','provider','a',2,1,1,1,1,true),
                ('sample','tenant','provider','b',2,1,1,1,0,false);
         INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,
             user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at)
         SELECT 'job-'||effective_user,namespace,tenant,provider,effective_user,
                1,'synthetic',1,'inline',1,''::bytea,clock_timestamp()+interval '1 hour'
           FROM scheduler_user_queues;
         UPDATE scheduler_partitions SET pending_count=2;
         INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,
             start_interval_us,next_allowed_at)
         VALUES ('provider','sample','tenant','provider','a',1000,now()+interval '1 minute');",
    ).execute(&f.pool).await?;
    let owner = CoordinatorId::new("owner")?;
    let partition = key();
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    if leased {
        sqlx::raw_sql(
            "UPDATE scheduler_jobs SET state='leased', lease_owner='worker', lease_token='token',
                 claimed_at=now(), attempt_started_at=now(), handoff_expires_at=now()+interval '1 second',
                 lease_expires_at=now()+interval '1 minute', max_lease_expires_at=now()+interval '2 minutes'
               WHERE effective_user='a';
             UPDATE scheduler_partitions SET in_flight=1;",
        ).execute(&f.pool).await?;
    } else {
        sqlx::query(
            "UPDATE scheduler_jobs SET state='retry_wait', previous_attempts=1, ready_at=now()
                     WHERE effective_user='a'",
        )
        .execute(&f.pool)
        .await?;
    }
    // Model a job lock held independently of the partition, including
    // contention from a late renewal on an older replica.
    let mut renewal = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs WHERE job_id='job-a' FOR UPDATE")
        .fetch_one(&mut *renewal)
        .await?;
    let ring = PostgresRingPreparationRepository::new(f.pool.clone());
    let result = tokio::select! {
        outcome = ring.prepare(&partition, &owner, fence, NonZeroU16::new(2).unwrap(), support::postgres::dispatch_limits()) => outcome?,
        waiter = support::postgres::wait_for_lock_waiter(&mut renewal) => {
            waiter?;
            panic!("preparation waited on the rate-blocked job");
        }
    };
    renewal.rollback().await?;
    let RingPreparationOutcome::Candidate(head) = result else {
        panic!("expected a candidate for b, got {result:?}");
    };
    assert_eq!(head.job_id.as_str(), "job-b");
    let credit: Vec<(i64, bool)> = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues ORDER BY effective_user",
    )
    .fetch_all(&f.pool)
    .await?;
    assert_eq!(credit, [(1, false), (1, true)]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn fifo_drift_releases_preparation_locks_before_returning()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    support::queue_drift::seed(&fixture).await?;
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    for case in ["skipped", "missing"] {
        if case == "missing" {
            sqlx::query("UPDATE scheduler_jobs SET state='cancelled'")
                .execute(&fixture.pool)
                .await?;
        }
        let (pool, cleanup) = support::release::gated_pool(&fixture).await?;
        let outcome = PostgresRingPreparationRepository::new(pool.clone())
            .prepare(
                &key(),
                &owner,
                fence,
                NonZeroU16::MIN,
                support::postgres::dispatch_limits(),
            )
            .await;
        // Drop-based rollback cannot run until this independent probe finishes.
        let probe = sqlx::query(
            "SELECT 1 FROM scheduler_partitions p
             JOIN scheduler_user_queues q USING (namespace, tenant, provider)
             JOIN scheduler_jobs j USING (namespace, tenant, provider, effective_user)
             WHERE j.user_sequence=1 FOR UPDATE OF p, q, j NOWAIT",
        )
        .fetch_one(&fixture.pool)
        .await;
        cleanup.add_permits(1);
        pool.close().await;
        assert_eq!(
            outcome,
            Err(RingPreparationError::InconsistentState),
            "{case}"
        );
        assert!(
            probe.is_ok(),
            "{case} left preparation locks held: {probe:?}"
        );
    }
    Ok(())
}
