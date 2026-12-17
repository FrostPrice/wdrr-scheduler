mod support {
    pub mod dispatch_deadline;
    pub mod postgres;
    pub mod queue_drift;
    pub mod release;
}

use std::num::NonZeroU16;
use std::time::Duration;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ClaimError, ClaimOutcome, ClaimRepository, ClaimTiming, CoordinatorId, CoordinatorRepository,
    ExecutionTiming, HandoffLimits, LeaseToken, NamespaceId, PartitionKey, ProviderId,
    ProviderLimits, RingPreparationOutcome, RingPreparationRepository, SchedulerFence, TenantId,
    WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresClaimRepository, PostgresCoordinatorRepository, PostgresRingPreparationRepository,
    migrate_postgres,
};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

fn limits() -> ClaimTiming {
    claim_limits(Duration::from_secs(30), Duration::from_secs(60))
}

fn claim_limits(lease: Duration, maximum: Duration) -> ClaimTiming {
    let timing = ExecutionTiming::new(Duration::from_millis(10), lease, maximum).unwrap();
    let handoff = HandoffLimits::new(
        2,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_millis(1), 2).unwrap(),
        timing,
    )
    .unwrap();
    ClaimTiming::new(timing, handoff).unwrap()
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn fenced_claim_reserves_once_and_revalidates_candidate_rate_and_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = limits();
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1000, 2, 1, 2, 2, \
         16, 10, 10, 1000, 2, 2)",
    )
    .execute(&fixture.pool)
    .await?;
    for user in ["a", "b"] {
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
             payload_bytes, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', $2, 1, \
             'synthetic', 1, 'inline', 1, decode('0102', 'hex'), \
             clock_timestamp() + interval '1 hour')",
        )
        .bind(format!("job-{user}"))
        .bind(user)
        .execute(&fixture.pool)
        .await?;
    }
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claims = PostgresClaimRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator-a")?;
    let worker = WorkerId::new("worker-a")?;
    let fence = coordinator
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    assert_eq!(fence, SchedulerFence::new(1)?);
    let RingPreparationOutcome::Candidate(first) = ring
        .prepare(
            &partition,
            &owner,
            fence,
            NonZeroU16::new(1).unwrap(),
            timing,
        )
        .await?
    else {
        panic!("expected first prepared head")
    };
    assert_eq!(first.job_id.as_str(), "job-a");
    let token_a = LeaseToken::new("lease-a")?;
    let token_race = LeaseToken::new("lease-race")?;
    let (left, right) = tokio::join!(
        claims.claim(&partition, &owner, fence, &first, &worker, &token_a, timing),
        claims.claim(
            &partition,
            &owner,
            fence,
            &first,
            &worker,
            &token_race,
            timing
        )
    );
    let outcomes = [left?, right?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, ClaimOutcome::Claimed(_)))
            .count(),
        1
    );
    let ClaimOutcome::Claimed(claimed) = outcomes
        .iter()
        .find(|outcome| matches!(outcome, ClaimOutcome::Claimed(_)))
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(claimed.job.id.as_str(), "job-a");
    assert_eq!(claimed.previous_attempts, 0);
    assert_eq!(
        claimed.job.payload,
        wdrr_scheduler_core::JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1, 2],
        }
    );
    assert!(claimed.handoff_expires_at < claimed.lease_expires_at);
    let winning_token = claimed.lease_token.clone();
    let counters: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(counters, (1, 1));
    let state: (String, String, i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT state, lease_owner, previous_attempts, claimed_at \
             FROM scheduler_jobs WHERE job_id = 'job-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state.0, "leased");
    assert_eq!(state.1, worker.as_str());
    assert_eq!(state.2, 0);
    assert!(state.3.is_some());
    let credit: (i64, bool) = sqlx::query_as(
        "SELECT deficit, visit_funded FROM scheduler_user_queues WHERE effective_user = 'a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(credit, (1, false));
    let slots: (Option<chrono::DateTime<chrono::Utc>>, i64) =
        sqlx::query_as("SELECT provider_next_slot_at, ring_turn FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(slots.0, None);
    assert_eq!(slots.1, 0);

    let RingPreparationOutcome::Candidate(second) = ring
        .prepare(
            &partition,
            &owner,
            fence,
            NonZeroU16::new(1).unwrap(),
            timing,
        )
        .await?
    else {
        panic!("expected second prepared head")
    };
    assert_eq!(second.job_id.as_str(), "job-b");
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() + interval '1 hour' WHERE job_id = 'job-b'")
        .execute(&fixture.pool)
        .await?;
    // The next dispatch uses SKIP LOCKED. A stale claim must release the
    // partition before returning, even while SQLx pool cleanup is suspended.
    let (pool, cleanup) = support::release::gated_pool(&fixture).await?;
    let result = PostgresClaimRepository::new(pool.clone())
        .claim(
            &partition, &owner, fence, &second, &worker, &token_a, timing,
        )
        .await;
    let probe = sqlx::query(
        "SELECT 1 FROM scheduler_partitions JOIN scheduler_user_queues \
         USING (namespace, tenant, provider) JOIN scheduler_jobs \
         USING (namespace, tenant, provider, effective_user) \
         WHERE job_id = 'job-b' FOR UPDATE NOWAIT",
    )
    .fetch_one(&fixture.pool)
    .await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(result?, ClaimOutcome::StaleCandidate);
    probe?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at = clock_timestamp() WHERE job_id = 'job-b'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET visit_funded = false WHERE effective_user = 'b'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::StaleCandidate
    );
    sqlx::query("UPDATE scheduler_user_queues SET visit_funded = true WHERE effective_user = 'b'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET provider_next_slot_at = \
         clock_timestamp() + interval '1 hour'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::RateUnavailable
    );
    sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at = NULL")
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
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::UserRateUnavailable
    );
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = NULL")
        .execute(&fixture.pool)
        .await?;
    // Reopening the slot does not restore the skipped visit. Prepare again.
    assert_eq!(
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::StaleCandidate
    );
    assert_eq!(
        ring.prepare(
            &partition,
            &owner,
            fence,
            NonZeroU16::new(2).unwrap(),
            timing
        )
        .await?,
        RingPreparationOutcome::Candidate(second.clone())
    );
    sqlx::query(
        "UPDATE scheduler_partitions SET in_flight = max_in_flight, unstarted = max_unstarted",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::CapacityUnavailable
    );
    sqlx::query("UPDATE scheduler_partitions SET in_flight = 1, unstarted = 1")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        claims
            .claim(
                &partition,
                &owner,
                fence,
                &second,
                &worker,
                &winning_token,
                timing
            )
            .await,
        Err(ClaimError::DuplicateLeaseToken)
    );
    let b_state: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'job-b'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(b_state, "pending");

    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_expires_at = \
         clock_timestamp() - interval '1 second'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        claims
            .claim(
                &partition, &owner, fence, &second, &worker, &token_a, timing
            )
            .await?,
        ClaimOutcome::StaleCoordinator
    );
    let other = CoordinatorId::new("coordinator-b")?;
    let token_b = LeaseToken::new("lease-b")?;
    let new_fence = coordinator
        .acquire(&partition, &other, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    assert_eq!(new_fence, SchedulerFence::new(2)?);
    sqlx::raw_sql(
        "CREATE FUNCTION delay_claim_queue_update() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$; \
         CREATE TRIGGER delay_claim_queue_update BEFORE UPDATE ON scheduler_user_queues \
         FOR EACH ROW EXECUTE FUNCTION delay_claim_queue_update();",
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
        claims
            .claim(
                &partition, &other, new_fence, &second, &worker, &token_b, timing
            )
            .await?,
        ClaimOutcome::StaleCoordinator
    );
    let after_expiry: (String, i64, bool) = sqlx::query_as(
        "SELECT j.state, q.deficit, q.visit_funded FROM scheduler_jobs j \
         JOIN scheduler_user_queues q ON q.namespace = j.namespace \
         AND q.tenant = j.tenant AND q.provider = j.provider \
         AND q.effective_user = j.effective_user WHERE j.job_id = 'job-b'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(after_expiry, ("pending".to_owned(), 2, true));
    sqlx::query("DROP TRIGGER delay_claim_queue_update ON scheduler_user_queues")
        .execute(&fixture.pool)
        .await?;
    let successor = CoordinatorId::new("coordinator-c")?;
    let final_fence = coordinator
        .acquire(&partition, &successor, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    assert_eq!(final_fence, SchedulerFence::new(3)?);
    assert!(matches!(
        claims
            .claim(
                &partition,
                &successor,
                final_fence,
                &second,
                &worker,
                &token_b,
                timing
            )
            .await?,
        ClaimOutcome::Claimed(_)
    ));
    let counters: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(counters, (2, 2));
    assert_eq!(
        claims
            .claim(
                &partition,
                &successor,
                final_fence,
                &second,
                &worker,
                &token_a,
                timing
            )
            .await?,
        ClaimOutcome::CapacityUnavailable
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn stored_head_cannot_skip_an_earlier_active_job() -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{EffectiveUserId, JobId, PreparedHead, RingPreparationError};
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    support::queue_drift::seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET ring_cursor=ring_position, ring_turn_end=ring_position FROM scheduler_user_queues")
        .execute(&fixture.pool).await?;
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let candidate = PreparedHead {
        effective_user: EffectiveUserId::new("user")?,
        job_id: JobId::new("job-2")?,
    };
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claims = PostgresClaimRepository::new(fixture.pool.clone());
    for leased in [false, true] {
        if leased {
            sqlx::query(
                "UPDATE scheduler_jobs SET state='leased', lease_owner='earlier', \
                lease_token='first-token', claimed_at=clock_timestamp(), \
                handoff_expires_at=clock_timestamp()+interval '1 minute', \
                lease_expires_at=clock_timestamp()+interval '1 hour', \
                max_lease_expires_at=clock_timestamp()+interval '2 hours' WHERE user_sequence=1",
            )
            .execute(&fixture.pool)
            .await?;
            sqlx::query("UPDATE scheduler_partitions SET in_flight=1, unstarted=1")
                .execute(&fixture.pool)
                .await?;
        }
        assert_eq!(
            ring.prepare(
                &partition,
                &owner,
                fence,
                NonZeroU16::new(1).unwrap(),
                limits()
            )
            .await,
            Err(RingPreparationError::InconsistentState)
        );
        assert!(matches!(
            claims
                .claim(
                    &partition,
                    &owner,
                    fence,
                    &candidate,
                    &WorkerId::new("worker")?,
                    &LeaseToken::new("token")?,
                    limits()
                )
                .await,
            Err(ClaimError::InconsistentState)
        ));
        let state: (i32, i32, i64, bool, i64) = sqlx::query_as(
            "SELECT in_flight, unstarted, deficit, visit_funded, \
         (SELECT count(*) FROM scheduler_jobs WHERE state='leased') \
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues",
        )
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(
            state,
            (
                i32::from(leased),
                i32::from(leased),
                1,
                true,
                i64::from(leased)
            )
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repairing_a_skipped_head_cannot_create_a_second_lease()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ActorId, EffectiveUserId, ErrorCode, JobId, PreparedHead, QueueRepairCommand,
        QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::PostgresQueueRepairRepository;

    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET state='leased', lease_owner='later', lease_token='later-token',
         claimed_at=clock_timestamp(), handoff_expires_at=clock_timestamp()+interval '1 minute',
         lease_expires_at=clock_timestamp()+interval '5 minutes',
         max_lease_expires_at=clock_timestamp()+interval '10 minutes' WHERE user_sequence=2;
         UPDATE scheduler_partitions SET in_flight=1, unstarted=1;",
    )
    .execute(&f.pool)
    .await?;
    let candidate = PreparedHead {
        effective_user: EffectiveUserId::new("user")?,
        job_id: JobId::new("job-1")?,
    };
    let repair = PostgresQueueRepairRepository::new(f.pool.clone())
        .repair_queue(&QueueRepairCommand {
            partition: key(),
            effective_user: candidate.effective_user.clone(),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("queue-drift")?,
            limit: ReconciliationLimit::new(2)?,
        })
        .await?;
    assert!(
        matches!(repair, QueueRepairOutcome::Repaired { corrected, .. } if corrected.head == Some(1))
    );
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let prepared = PostgresRingPreparationRepository::new(f.pool.clone())
        .prepare(&key(), &owner, fence, NonZeroU16::MIN, limits())
        .await?;
    let credit: (i64, bool) =
        sqlx::query_as("SELECT deficit, visit_funded FROM scheduler_user_queues")
            .fetch_one(&f.pool)
            .await?;

    // Even a caller holding a funded candidate must be unable to lease it.
    sqlx::query("UPDATE scheduler_user_queues SET deficit=1, visit_funded=true")
        .execute(&f.pool)
        .await?;
    let claimed = PostgresClaimRepository::new(f.pool.clone())
        .claim(
            &key(),
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new("other-token")?,
            limits(),
        )
        .await;
    assert!(matches!(claimed, Err(ClaimError::InconsistentState)));
    assert_eq!(prepared, RingPreparationOutcome::Continue);
    assert_eq!(credit, (0, false));
    let state: (i32, i32, i64, bool, Vec<String>) = sqlx::query_as(
        "SELECT in_flight, unstarted, deficit, visit_funded,
         ARRAY(SELECT lease_token FROM scheduler_jobs WHERE state='leased')
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (1, 1, 1, true, vec!["later-token".into()]));

    // Restore the credit left by repair, then let two handoff reapers compete.
    use wdrr_scheduler_core::HandoffRecoveryRepository;
    use wdrr_scheduler_postgres::PostgresHandoffRecoveryRepository;
    sqlx::raw_sql(
        "UPDATE scheduler_user_queues SET deficit=0, visit_funded=false;
         UPDATE scheduler_jobs SET handoff_expires_at=clock_timestamp() WHERE user_sequence=2;",
    )
    .execute(&f.pool)
    .await?;
    let recovery = PostgresHandoffRecoveryRepository::new(f.pool.clone());
    let (a, b) = tokio::join!(
        recovery.recover_expired(NonZeroU16::MIN),
        recovery.recover_expired(NonZeroU16::MIN)
    );
    let released: Vec<_> = a?.recovered.into_iter().chain(b?.recovered).collect();
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].job_id.as_str(), "job-2");
    assert_eq!(released[0].truncated_credit, 1);
    let after: (i32, i32, i64, i64, bool, i64, String) = sqlx::query_as(
        "SELECT in_flight, unstarted, head_sequence, deficit, visit_funded, q.pending_count, state
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs
         WHERE user_sequence=2 AND lease_token IS NULL",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(after, (0, 0, 1, 0, false, 2, "pending".into()));
    let prepared = PostgresRingPreparationRepository::new(f.pool.clone())
        .prepare(&key(), &owner, fence, NonZeroU16::MIN, limits())
        .await?;
    assert_eq!(
        prepared,
        RingPreparationOutcome::Candidate(candidate.clone())
    );
    assert!(matches!(
        PostgresClaimRepository::new(f.pool.clone())
            .claim(
                &key(),
                &owner,
                fence,
                &candidate,
                &WorkerId::new("worker")?,
                &LeaseToken::new("fresh-token")?,
                limits()
            )
            .await?,
        ClaimOutcome::Claimed(_)
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn extreme_lease_durations_are_capped_by_the_job_deadline()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::query("UPDATE scheduler_user_queues SET head_sequence=1")
        .execute(&f.pool)
        .await?;
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    use wdrr_scheduler_core::{DeclineOutcome, DeclineRepository};
    use wdrr_scheduler_postgres::PostgresDeclineRepository;
    let maximum = Duration::from_micros(i64::MAX as u64);
    let ring = PostgresRingPreparationRepository::new(f.pool.clone());
    let claims = PostgresClaimRepository::new(f.pool.clone());
    for (lease, token) in [(Duration::from_secs(30), "short"), (maximum, "long")] {
        let timing = claim_limits(lease, maximum);
        let RingPreparationOutcome::Candidate(head) = ring
            .prepare(
                &partition,
                &owner,
                fence,
                NonZeroU16::new(3).unwrap(),
                timing,
            )
            .await?
        else {
            panic!("job must be eligible")
        };
        let ClaimOutcome::Claimed(claim) = claims
            .claim(
                &partition,
                &owner,
                fence,
                &head,
                &WorkerId::new("worker")?,
                &LeaseToken::new(token)?,
                timing,
            )
            .await?
        else {
            panic!("expected claim")
        };
        let bounds: (bool, bool) = sqlx::query_as(
            "SELECT max_lease_expires_at = expires_at,
                    lease_expires_at = CASE WHEN $2 THEN expires_at ELSE claimed_at + interval '30 seconds' END
             FROM scheduler_jobs WHERE lease_token=$1"
        ).bind(token).bind(lease == maximum).fetch_one(&f.pool).await?;
        assert_eq!(bounds, (true, true));
        assert_eq!(
            claim.lease_expires_at == claim.job.expires_at,
            lease == maximum
        );
        assert!(matches!(
            PostgresDeclineRepository::new(f.pool.clone())
                .decline(&claim)
                .await?,
            DeclineOutcome::Declined { .. }
        ));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn dispatch_rolls_back_when_final_partition_write_outlasts_authority()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::query("UPDATE scheduler_user_queues SET head_sequence=1")
        .execute(&f.pool)
        .await?;
    let partition = key();
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(f.pool.clone());
    let prepare = async || {
        ring.prepare(&partition, &owner, fence, NonZeroU16::MIN, limits())
            .await
    };
    let RingPreparationOutcome::Candidate(head) = prepare().await? else {
        panic!("expected candidate")
    };
    support::dispatch_deadline::delay_write(
        &f, "ring_cursor ON scheduler_partitions",
        "LEAST(NEW.coordinator_expires_at, (SELECT handoff_expires_at FROM scheduler_jobs WHERE state='leased'))",
    ).await?;
    let claims = PostgresClaimRepository::new(f.pool.clone());
    let claim = async |token: &str| -> Result<_, Box<dyn std::error::Error>> {
        Ok(claims
            .claim(
                &partition,
                &owner,
                fence,
                &head,
                &WorkerId::new("worker")?,
                &LeaseToken::new(token)?,
                limits(),
            )
            .await?)
    };
    let state = async || {
        sqlx::query_as::<_, (i32, i32, i64, bool, i64)>(
            "SELECT in_flight, unstarted, deficit, visit_funded,
             (SELECT count(*) FROM scheduler_jobs WHERE lease_token IS NOT NULL)
             FROM scheduler_partitions CROSS JOIN scheduler_user_queues",
        )
        .fetch_one(&f.pool)
        .await
    };
    assert_eq!(claim("handoff").await?, ClaimOutcome::StaleCandidate);
    assert_eq!(state().await?, (0, 0, 1, true, 0));
    let arm = async || {
        sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()+interval '500 milliseconds'")
            .execute(&f.pool).await
    };
    arm().await?;
    assert_eq!(claim("fence").await?, ClaimOutcome::StaleCoordinator);
    assert_eq!(state().await?, (0, 0, 1, true, 0));
    sqlx::query("UPDATE scheduler_user_queues SET deficit=0, visit_funded=false")
        .execute(&f.pool)
        .await?;
    arm().await?;
    assert_eq!(prepare().await?, RingPreparationOutcome::StaleCoordinator);
    assert_eq!(state().await?, (0, 0, 0, false, 0));
    assert_eq!(support::dispatch_deadline::waits(&f).await?, 3);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn claim_rejects_inconsistent_counts_even_with_an_unready_successor()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::query("UPDATE scheduler_user_queues SET head_sequence=1")
        .execute(&f.pool)
        .await?;
    let partition = key();
    let owner = CoordinatorId::new("owner")?;
    let fence = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let RingPreparationOutcome::Candidate(head) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(&partition, &owner, fence, NonZeroU16::MIN, limits())
            .await?
    else {
        panic!("expected prepared head")
    };
    let repo = PostgresClaimRepository::new(f.pool.clone());
    let worker = WorkerId::new("worker")?;
    for (token, drift) in [
        ("count", "UPDATE scheduler_user_queues SET pending_count=3"),
        (
            "successor",
            "UPDATE scheduler_user_queues SET pending_count=2;
             UPDATE scheduler_jobs SET user_sequence=3 WHERE user_sequence=2",
        ),
        (
            "gap",
            "UPDATE scheduler_user_queues SET pending_count=3, next_sequence=4",
        ),
        (
            "attempts",
            "UPDATE scheduler_user_queues SET pending_count=2, next_sequence=3;
             UPDATE scheduler_jobs SET user_sequence=2 WHERE user_sequence=3;
             UPDATE scheduler_jobs SET previous_attempts=2147483647 WHERE user_sequence=1",
        ),
        (
            "settlement",
            "UPDATE scheduler_jobs SET previous_attempts=0, transition_version=9223372036854775806
             WHERE user_sequence=1",
        ),
        (
            "claim",
            "UPDATE scheduler_jobs SET transition_version=9223372036854775807 WHERE user_sequence=1",
        ),
        (
            "ready",
            "UPDATE scheduler_jobs SET transition_version=0 WHERE user_sequence=1;
             UPDATE scheduler_user_queues SET pending_count=1",
        ),
        (
            "future",
            "UPDATE scheduler_jobs SET ready_at=now()+interval '1 minute' WHERE user_sequence=2",
        ),
        (
            "singleton",
            "UPDATE scheduler_jobs SET state='expired' WHERE user_sequence=2;
                       UPDATE scheduler_user_queues SET pending_count=2",
        ),
    ] {
        sqlx::raw_sql(drift).execute(&f.pool).await?;
        assert!(
            matches!(
                repo.claim(
                    &partition,
                    &owner,
                    fence,
                    &head,
                    &worker,
                    &LeaseToken::new(token)?,
                    limits()
                )
                .await,
                Err(ClaimError::InconsistentState)
            ),
            "{token}"
        );
        let state: (i32, i32, i64, bool, i64) = sqlx::query_as(
            "SELECT in_flight, unstarted, deficit, visit_funded,
             (SELECT count(*) FROM scheduler_jobs WHERE lease_token IS NOT NULL)
             FROM scheduler_partitions CROSS JOIN scheduler_user_queues",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(state, (0, 0, 1, true, 0));
    }
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET state='pending' WHERE user_sequence=2;
                   UPDATE scheduler_jobs SET transition_version=9223372036854775805,
                   previous_attempts=2147483646 WHERE user_sequence=1",
    )
    .execute(&f.pool)
    .await?;
    assert!(matches!(
        repo.claim(
            &partition,
            &owner,
            fence,
            &head,
            &worker,
            &LeaseToken::new("fixed")?,
            limits()
        )
        .await?,
        ClaimOutcome::Claimed(_)
    ));
    Ok(())
}
