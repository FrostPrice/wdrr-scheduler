mod support {
    pub mod dispatch_deadline;
    pub mod postgres;
    pub mod transaction_retry;
}

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AttemptStartBlock, AttemptStartError, AttemptStartOutcome, AttemptStartRepository,
    ClaimOutcome, ClaimRepository, ClaimTiming, ClaimedJob, CoordinatorId, CoordinatorRepository,
    DeclineOutcome, DeclineRepository, ExecutionTiming, HandoffLimits, HandoffRecoveryRepository,
    JobPayload, LeaseRenewalError, LeaseRenewalOutcome, LeaseRenewalRepository, LeaseToken,
    NamespaceId, PartitionKey, ProviderId, ProviderLimits, RingPreparationOutcome,
    RingPreparationRepository, StartedAttempt, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresAttemptStartRepository, PostgresClaimRepository, PostgresCoordinatorRepository,
    PostgresDeclineRepository, PostgresHandoffRecoveryRepository, PostgresLeaseRenewalRepository,
    PostgresRingPreparationRepository, migrate_postgres,
};

fn key(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}

async fn seed(
    fixture: &PostgresFixture,
    provider: &str,
    user: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', $1, 1, 'tenant', 1000000, 1, 1, 1, 1, \
         16, 10, 10, 1000000, 2, 2) ON CONFLICT (namespace, tenant, provider) DO NOTHING",
    )
    .bind(provider)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', $1, $2, 2, 1, 1, 1)",
    )
    .bind(provider)
    .bind(user)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, \
         payload_bytes, expires_at) VALUES ($1, 'sample', 'tenant', $2, $3, \
         1, 'synthetic', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')",
    )
    .bind(format!("job-{provider}-{user}"))
    .bind(provider)
    .bind(user)
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

async fn claim(
    fixture: &PostgresFixture,
    provider: &str,
    user: &str,
) -> Result<ClaimedJob, Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        2,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_secs(1), 2)?,
        timing,
    )?;
    let partition = key(provider);
    let owner = CoordinatorId::new(format!("coordinator-{provider}"))?;
    let worker = WorkerId::new(format!("worker-{provider}-{user}"))?;
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claims = PostgresClaimRepository::new(fixture.pool.clone());
    let fence = coordinator
        .acquire(&partition, &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let mut candidate = None;
    for _ in 0..3 {
        if let RingPreparationOutcome::Candidate(head) = ring
            .prepare(
                &partition,
                &owner,
                fence,
                NonZeroU16::new(3).unwrap(),
                ClaimTiming::new(timing, handoff).unwrap(),
            )
            .await?
            && head.effective_user.as_str() == user
        {
            candidate = Some(head);
            break;
        }
    }
    let head = candidate.expect("prepared user must become candidate");
    static TOKENS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let ordinal = TOKENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let token = LeaseToken::new(format!("lease-{provider}-{user}-{ordinal}"))?;
    let ClaimOutcome::Claimed(claim) = claims
        .claim(
            &partition,
            &owner,
            fence,
            &head,
            &worker,
            &token,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    else {
        panic!("prepared head must be claimable")
    };
    Ok(*claim)
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn attempt_start_refuses_fifo_drift_before_charging_rates()
-> Result<(), Box<dyn std::error::Error>> {
    use support::transaction_retry::snapshot;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f, "one", "user").await?;
    let handoff = claim(&f, "one", "user").await?;
    let starts = PostgresAttemptStartRepository::new(f.pool.clone());
    // Each mismatch appears after a valid reservation. The stored head
    // still points at this lease, so a pointer check alone would pass.
    for drift in [
        "UPDATE scheduler_user_queues SET pending_count=2",
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user,
           user_sequence, application_reference, cost, payload_kind, payload_version,
           payload_bytes, expires_at) VALUES ('other','sample','tenant','one','user',
           3,'synthetic',1,'inline',1,''::bytea,clock_timestamp()+interval '1 hour');
         UPDATE scheduler_user_queues SET next_sequence=3",
        "UPDATE scheduler_user_queues SET next_sequence=4, pending_count=1",
        "UPDATE scheduler_jobs SET user_sequence=4 WHERE state='leased';
         UPDATE scheduler_user_queues SET head_sequence=4, next_sequence=6, pending_count=2",
    ] {
        sqlx::raw_sql(drift).execute(&f.pool).await?;
        let before = snapshot(&f).await?;
        assert_eq!(
            starts.start(&handoff).await,
            Err(AttemptStartError::InconsistentState),
            "{drift}"
        );
        assert_eq!(snapshot(&f).await?, before);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn renewal_cannot_revive_a_lease_that_expires_during_the_write()
-> Result<(), Box<dyn std::error::Error>> {
    use support::transaction_retry::snapshot;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f, "one", "user").await?;
    let handoff = claim(&f, "one", "user").await?;
    let AttemptStartOutcome::Started(attempt) = PostgresAttemptStartRepository::new(f.pool.clone())
        .start(&handoff)
        .await?
    else {
        panic!("expected started attempt")
    };
    sqlx::query(
        "UPDATE scheduler_jobs SET handoff_expires_at=clock_timestamp(),
        lease_expires_at=clock_timestamp()+interval '500 milliseconds'",
    )
    .execute(&f.pool)
    .await?;
    support::dispatch_deadline::delay_write(
        &f,
        "lease_expires_at ON scheduler_jobs",
        "OLD.lease_expires_at",
    )
    .await?;
    let before = snapshot(&f).await?;
    let repo = PostgresLeaseRenewalRepository::new(f.pool.clone());
    assert_eq!(
        repo.renew(&attempt, Duration::from_secs(30)).await?,
        LeaseRenewalOutcome::StaleLease
    );
    assert_eq!(support::dispatch_deadline::waits(&f).await?, 1);
    assert_eq!(snapshot(&f).await?, before);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn exhausted_transition_version_blocks_start_and_decline()
-> Result<(), Box<dyn std::error::Error>> {
    use support::transaction_retry::snapshot;
    use wdrr_scheduler_core::DeclineError;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f, "one", "user").await?;
    let handoff = claim(&f, "one", "user").await?;
    sqlx::query("UPDATE scheduler_jobs SET transition_version=$1")
        .bind(i64::MAX)
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await?;
    assert_eq!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&handoff)
            .await,
        Err(AttemptStartError::InconsistentState)
    );
    assert_eq!(
        PostgresDeclineRepository::new(f.pool.clone())
            .decline(&handoff)
            .await,
        Err(DeclineError::InconsistentState)
    );
    assert_eq!(snapshot(&f).await?, before);
    // Reserve the last version for terminal settlement. A direct completion
    // is still possible after attempt start, a return to pending is not.
    sqlx::query("UPDATE scheduler_jobs SET transition_version=$1")
        .bind(i64::MAX - 1)
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await?;
    assert_eq!(
        PostgresDeclineRepository::new(f.pool.clone())
            .decline(&handoff)
            .await,
        Err(DeclineError::InconsistentState)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert!(matches!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&handoff)
            .await?,
        AttemptStartOutcome::Started(_)
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn decline_refunds_once_and_rejects_started_attempts()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture, "one", "user-a").await?;
    let unstarted = claim(&fixture, "one", "user-a").await?;
    let declines = PostgresDeclineRepository::new(fixture.pool.clone());
    let before: i64 = sqlx::query_scalar(
        "SELECT deficit FROM scheduler_user_queues WHERE provider = 'one' AND effective_user = 'user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        declines.decline(&unstarted).await?,
        DeclineOutcome::Declined {
            truncated_credit: 0
        }
    );
    assert_eq!(
        declines.decline(&unstarted).await?,
        DeclineOutcome::StaleLease
    );
    let state: (String, Option<String>, i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT state, lease_token, previous_attempts, attempt_started_at FROM scheduler_jobs WHERE job_id = 'job-one-user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("pending".into(), None, 0, None));
    let after: i64 = sqlx::query_scalar(
        "SELECT deficit FROM scheduler_user_queues WHERE provider = 'one' AND effective_user = 'user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(after, before + 1);
    let capacity: (i32, i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT in_flight, unstarted, provider_next_slot_at FROM scheduler_partitions WHERE provider = 'one'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(capacity, (0, 0, None));
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE job_id = 'job-one-user-a' AND action = 'unstarted_decline'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(count, 1);

    seed(&fixture, "two", "user-b").await?;
    let started_claim = claim(&fixture, "two", "user-b").await?;
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    assert!(matches!(
        starts.start(&started_claim).await?,
        AttemptStartOutcome::Started(_)
    ));
    assert_eq!(
        declines.decline(&started_claim).await?,
        DeclineOutcome::AlreadyStarted
    );
    let capacity: (i32, i32) = sqlx::query_as(
        "SELECT in_flight, unstarted FROM scheduler_partitions WHERE provider = 'two'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(capacity, (1, 0));

    seed(&fixture, "three", "user-c").await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET base_quantum = 2, max_deficit = 2 WHERE provider = 'three'",
    )
    .execute(&fixture.pool)
    .await?;
    let capped = claim(&fixture, "three", "user-c").await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET base_quantum = 1, max_deficit = 1 WHERE provider = 'three'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        declines.decline(&capped).await?,
        DeclineOutcome::Declined {
            truncated_credit: 1
        }
    );
    let audit: String = sqlx::query_scalar(
        "SELECT reason FROM scheduler_audit WHERE job_id = 'job-three-user-c' AND action = 'unstarted_decline'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, "truncated_credit=1");

    seed(&fixture, "four", "user-d").await?;
    let cancellation_claim = claim(&fixture, "four", "user-d").await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET cancellation_requested = true WHERE job_id = 'job-four-user-d'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        declines.decline(&cancellation_claim).await?,
        DeclineOutcome::CancellationRequested
    );
    let preserved: (String, Option<String>, i32, i32) = sqlx::query_as(
        "SELECT j.state, j.lease_token, p.in_flight, p.unstarted FROM scheduler_jobs j \
         JOIN scheduler_partitions p USING (namespace, tenant, provider) \
         WHERE j.job_id = 'job-four-user-d'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        preserved,
        (
            "leased".into(),
            Some(cancellation_claim.lease_token.as_str().into()),
            1,
            1
        )
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn expired_handoff_recovery_is_bounded_and_once_only()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture, "one", "user-a").await?;
    seed(&fixture, "one", "user-b").await?;
    let first = claim(&fixture, "one", "user-a").await?;
    let second = claim(&fixture, "one", "user-b").await?;
    let reaper = PostgresHandoffRecoveryRepository::new(fixture.pool.clone());
    let one = NonZeroU16::new(1).unwrap();
    assert!(reaper.recover_expired(one).await?.recovered.is_empty());
    sqlx::query(
        "UPDATE scheduler_jobs SET handoff_expires_at = clock_timestamp() - interval '1 second' \
         WHERE provider = 'one' AND state = 'leased'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(reaper.recover_expired(one).await?.recovered.len(), 1);
    let (left, right) = tokio::join!(reaper.recover_expired(one), reaper.recover_expired(one));
    assert_eq!(left?.recovered.len() + right?.recovered.len(), 1);
    assert!(reaper.recover_expired(one).await?.recovered.is_empty());
    let state: (i32, i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT in_flight, unstarted, provider_next_slot_at FROM scheduler_partitions WHERE provider = 'one'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, (0, 0, None));
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE provider = 'one' AND state = 'pending' \
         AND lease_token IS NULL AND previous_attempts = 0 AND attempt_started_at IS NULL",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(pending, 2);
    let audited: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE provider = 'one' AND action = 'unstarted_decline' \
         AND actor = 'handoff_reaper'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audited, 2);
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    assert_eq!(starts.start(&first).await?, AttemptStartOutcome::StaleLease);
    assert_eq!(
        starts.start(&second).await?,
        AttemptStartOutcome::StaleLease
    );
    assert_eq!(
        PostgresDeclineRepository::new(fixture.pool.clone())
            .decline(&first)
            .await?,
        DeclineOutcome::StaleLease
    );

    seed(&fixture, "two", "user-c").await?;
    let started = claim(&fixture, "two", "user-c").await?;
    assert!(matches!(
        starts.start(&started).await?,
        AttemptStartOutcome::Started(_)
    ));
    sqlx::query(
        "UPDATE scheduler_jobs SET handoff_expires_at = clock_timestamp() - interval '1 second' \
         WHERE provider = 'two'",
    )
    .execute(&fixture.pool)
    .await?;
    assert!(reaper.recover_expired(one).await?.recovered.is_empty());
    let in_flight: i32 =
        sqlx::query_scalar("SELECT in_flight FROM scheduler_partitions WHERE provider = 'two'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(in_flight, 1);

    seed(&fixture, "three", "user-d").await?;
    let _cancelled = claim(&fixture, "three", "user-d").await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET cancellation_requested = true, \
         handoff_expires_at = clock_timestamp() - interval '1 second' \
         WHERE provider = 'three'",
    )
    .execute(&fixture.pool)
    .await?;
    seed(&fixture, "four", "user-e").await?;
    let _business_expired = claim(&fixture, "four", "user-e").await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET expires_at = clock_timestamp() - interval '1 second', \
         handoff_expires_at = clock_timestamp() - interval '1 second' \
         WHERE provider = 'four'",
    )
    .execute(&fixture.pool)
    .await?;
    assert!(
        reaper
            .recover_expired(NonZeroU16::new(4).unwrap())
            .await?
            .recovered
            .is_empty()
    );
    let terminal_deferred: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE provider IN ('three', 'four') AND state = 'leased'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(terminal_deferred, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn started_lease_renewal_stays_within_claim_lifetime()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture, "renew", "user-a").await?;
    let claim = claim(&fixture, "renew", "user-a").await?;
    let renewals = PostgresLeaseRenewalRepository::new(fixture.pool.clone());
    let unstarted = StartedAttempt::from_committed_start(claim.clone())?;
    assert_eq!(
        renewals.renew(&unstarted, Duration::from_secs(45)).await?,
        LeaseRenewalOutcome::NotStarted
    );
    assert_eq!(
        renewals.renew(&unstarted, Duration::ZERO).await,
        Err(LeaseRenewalError::InvalidDuration)
    );
    assert_eq!(
        renewals.renew(&unstarted, Duration::from_nanos(1)).await,
        Err(LeaseRenewalError::InvalidDuration)
    );
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let AttemptStartOutcome::Started(started) = starts.start(&claim).await? else {
        panic!("attempt must start")
    };
    let max: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT max_lease_expires_at FROM scheduler_jobs WHERE job_id = 'job-renew-user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    let LeaseRenewalOutcome::Renewed { expires_at: first } =
        renewals.renew(&started, Duration::from_secs(45)).await?
    else {
        panic!("started lease must extend")
    };
    assert!(first > claim.lease_expires_at);
    assert!(first <= SystemTime::from(max));
    let maximum = Duration::from_micros(i64::MAX as u64);
    assert_eq!(
        renewals
            .renew(&started, maximum + Duration::from_micros(1))
            .await,
        Err(LeaseRenewalError::InvalidDuration)
    );
    let LeaseRenewalOutcome::Renewed { expires_at: capped } =
        renewals.renew(&started, maximum).await?
    else {
        panic!("lease must extend to its cap")
    };
    assert_eq!(capped, SystemTime::from(max));
    assert_eq!(
        renewals.renew(&started, maximum).await?,
        LeaseRenewalOutcome::Unchanged { expires_at: capped }
    );
    // Simulate an older lease whose stored maximum exceeds the business window.
    let deadline: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "UPDATE scheduler_jobs SET expires_at=max_lease_expires_at+interval '1 second',
             max_lease_expires_at=max_lease_expires_at+interval '1 minute'
         WHERE job_id='job-renew-user-a' RETURNING expires_at",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        renewals.renew(&started, maximum).await?,
        LeaseRenewalOutcome::Renewed {
            expires_at: deadline.into()
        }
    );
    let mut forged_claim = claim.clone();
    forged_claim.lease_token = LeaseToken::new("wrong-token")?;
    let forged = StartedAttempt::from_committed_start(forged_claim)?;
    assert_eq!(
        renewals.renew(&forged, Duration::from_secs(45)).await?,
        LeaseRenewalOutcome::StaleLease
    );
    let mut wrong_attempt_claim = claim.clone();
    wrong_attempt_claim.previous_attempts = 1;
    let wrong_attempt = StartedAttempt::from_committed_start(wrong_attempt_claim)?;
    assert_eq!(
        renewals
            .renew(&wrong_attempt, Duration::from_secs(45))
            .await?,
        LeaseRenewalOutcome::StaleLease
    );
    let counts: (i32, i32) = sqlx::query_as(
        "SELECT in_flight, unstarted FROM scheduler_partitions WHERE provider = 'renew'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counts, (1, 0));
    sqlx::query(
        "UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second', \
         handoff_expires_at = clock_timestamp() - interval '2 seconds' \
         WHERE job_id = 'job-renew-user-a'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        renewals.renew(&started, Duration::from_secs(45)).await?,
        LeaseRenewalOutcome::StaleLease
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn attempt_start_serializes_scoped_user_and_provider_slots()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture, "one", "user-a").await?;
    seed(&fixture, "one", "user-b").await?;
    seed(&fixture, "two", "user-a").await?;
    let first = claim(&fixture, "one", "user-a").await?;
    let second = claim(&fixture, "one", "user-b").await?;
    let cross_provider = claim(&fixture, "two", "user-a").await?;
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());

    let mut forged = first.clone();
    forged.lease_token = LeaseToken::new("wrong-token")?;
    assert_eq!(
        starts.start(&forged).await?,
        AttemptStartOutcome::StaleLease
    );
    let mut changed_payload = first.clone();
    if let JobPayload::Inline { ref mut bytes, .. } = changed_payload.job.payload {
        bytes.push(9);
    }
    assert_eq!(
        starts.start(&changed_payload).await?,
        AttemptStartOutcome::StaleLease
    );

    let AttemptStartOutcome::Started(started) = starts.start(&first).await? else {
        panic!("first attempt must start")
    };
    assert_eq!(started.attempt_number().get(), 1);
    let first_rate_anchor: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT provider_last_start_at FROM scheduler_partitions WHERE provider = 'one'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(first_rate_anchor.is_some());

    assert_eq!(
        starts.start(&first).await?,
        AttemptStartOutcome::AlreadyStarted
    );
    assert_eq!(
        starts.start(&second).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::ProviderRate)
    );
    assert_eq!(
        starts.start(&cross_provider).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::UserRate)
    );
    let rate_metadata: (i64, bool, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT provider_rate_version, provider_next_slot_at - provider_last_start_at = provider_start_interval_us * interval '1 microsecond', provider_last_start_at FROM scheduler_partitions WHERE provider = 'one'"
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(rate_metadata, (1, true, first_rate_anchor));
    let blocked_anchor: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT provider_last_start_at FROM scheduler_partitions WHERE provider = 'two'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(blocked_anchor.is_none());
    let first_state: (i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT previous_attempts, attempt_started_at FROM scheduler_jobs \
         WHERE job_id = 'job-one-user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(first_state.0, 1);
    assert!(first_state.1.is_some());
    let counters: Vec<(String, i32, i32, Option<chrono::DateTime<chrono::Utc>>)> = sqlx::query_as(
        "SELECT provider, in_flight, unstarted, provider_next_slot_at \
             FROM scheduler_partitions ORDER BY provider",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(counters[0].0, "one");
    assert_eq!((counters[0].1, counters[0].2), (2, 1));
    assert!(counters[0].3.is_some());
    assert_eq!(counters[1].0, "two");
    assert_eq!((counters[1].1, counters[1].2), (1, 1));
    assert!(counters[1].3.is_none());
    let user_rate: (i64, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT policy_version, next_allowed_at FROM scheduler_user_rates \
         WHERE scope = 'tenant' AND effective_user = 'user-a'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(user_rate.0, 1);
    assert!(user_rate.1.is_some());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scheduler_user_rates WHERE effective_user = 'user-b'",
        )
        .fetch_one(&fixture.pool)
        .await?,
        0
    );

    sqlx::query(
        "INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, \
         start_interval_us, policy_version) VALUES \
         ('tenant', 'sample', 'tenant', '', 'user-b', 1000000, 2)",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        starts.start(&second).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::PolicyChanged)
    );
    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused' WHERE provider = 'two'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        starts.start(&cross_provider).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::PartitionMode)
    );

    // Different provider partitions must still serialize on one tenant rate
    // row, even when their workers try to start at the same time.
    seed(&fixture, "three", "user-x").await?;
    seed(&fixture, "four", "user-x").await?;
    let third = claim(&fixture, "three", "user-x").await?;
    let fourth = claim(&fixture, "four", "user-x").await?;
    let (left, right) = tokio::join!(starts.start(&third), starts.start(&fourth));
    let outcomes = [left?, right?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, AttemptStartOutcome::Started(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| {
                **outcome == AttemptStartOutcome::Blocked(AttemptStartBlock::UserRate)
            })
            .count(),
        1
    );
    let charged: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE effective_user = 'user-x' \
         AND attempt_started_at IS NOT NULL",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(charged, 1);

    seed(&fixture, "five", "user-late").await?;
    let mut late = claim(&fixture, "five", "user-late").await?;
    let shortened: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "UPDATE scheduler_jobs SET handoff_expires_at = \
         clock_timestamp() + interval '100 milliseconds' WHERE job_id = 'job-five-user-late' \
         RETURNING handoff_expires_at",
    )
    .fetch_one(&fixture.pool)
    .await?;
    late.handoff_expires_at = SystemTime::from(shortened);
    sqlx::raw_sql(
        "CREATE FUNCTION delay_attempt_marker() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$; \
         CREATE TRIGGER delay_attempt_marker BEFORE UPDATE ON scheduler_jobs \
         FOR EACH ROW WHEN (NEW.attempt_started_at IS DISTINCT FROM OLD.attempt_started_at) \
         EXECUTE FUNCTION delay_attempt_marker();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        starts.start(&late).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::HandoffExpired)
    );
    let late_state: (i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT previous_attempts, attempt_started_at FROM scheduler_jobs \
         WHERE job_id = 'job-five-user-late'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(late_state, (0, None));
    let late_partition: (i32, i32, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT in_flight, unstarted, provider_next_slot_at FROM scheduler_partitions \
         WHERE provider = 'five'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(late_partition, (1, 1, None));
    let late_rates: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_user_rates WHERE effective_user = 'user-late'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(late_rates, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn changed_provider_spacing_is_rechecked_by_an_existing_unstarted_claim()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ActorId, ErrorCode, ProviderRateCommand, ProviderRateInspectionRepository,
        ProviderRateLimit, ProviderRateOutcome, ProviderRateRepository,
    };
    use wdrr_scheduler_postgres::PostgresProviderRateRepository;
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture, "one", "user-a").await?;
    seed(&fixture, "one", "user-b").await?;
    let first = claim(&fixture, "one", "user-a").await?;
    let second = claim(&fixture, "one", "user-b").await?;
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    assert!(matches!(
        starts.start(&first).await?,
        AttemptStartOutcome::Started(_)
    ));
    let rates = PostgresProviderRateRepository::new(fixture.pool.clone());
    let before = rates.provider_rate(&key("one")).await?.unwrap();
    let command = ProviderRateCommand {
        partition: key("one"),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("rate-tuning")?,
        rate: ProviderRateLimit::new(Duration::from_secs(3600))?,
    };
    let updated = match rates.set_provider_rate(&command).await? {
        ProviderRateOutcome::Changed(snapshot) => snapshot,
        other => panic!("expected update: {other:?}"),
    };
    assert_eq!(updated.version, 2);
    assert_eq!(
        updated.last_authorized_start_at,
        before.last_authorized_start_at
    );
    assert_eq!(
        updated
            .next_slot_at
            .unwrap()
            .duration_since(updated.last_authorized_start_at.unwrap())?,
        Duration::from_secs(3600)
    );
    assert_eq!(
        starts.start(&second).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::ProviderRate)
    );
    let leased: (String, Option<String>, i32) = sqlx::query_as("SELECT state, lease_token, previous_attempts FROM scheduler_jobs WHERE job_id = 'job-one-user-b'").fetch_one(&fixture.pool).await?;
    assert_eq!(
        leased,
        ("leased".into(), Some(second.lease_token.as_str().into()), 0)
    );
    assert!(matches!(
        PostgresDeclineRepository::new(fixture.pool.clone())
            .decline(&second)
            .await?,
        DeclineOutcome::Declined { .. }
    ));
    assert_eq!(rates.provider_rate(&key("one")).await?.unwrap(), updated);
    let permits: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(permits, (1, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shared_user_update_fences_old_claims_and_new_claims_use_one_cross_partition_slot()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ActorId, EffectiveUserId, ErrorCode, QueueDispatchBlock, QueueDispatchInspectionRepository,
        UserRateCommand, UserRateInspectionRepository, UserRateLimit, UserRateOutcome,
        UserRateRepository, UserRateScope,
    };
    use wdrr_scheduler_postgres::{PostgresInspectionRepository, PostgresUserRateRepository};
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f, "one", "shared").await?;
    seed(&f, "two", "shared").await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us) VALUES ('tenant', 'sample', 'tenant', '', 'shared', 1000000)").execute(&f.pool).await?;
    let first = claim(&f, "one", "shared").await?;
    let second = claim(&f, "two", "shared").await?;
    let repo = PostgresUserRateRepository::new(f.pool.clone());
    let cmd = UserRateCommand {
        key: UserRateScope::TenantGlobal.key(&key("one"), &EffectiveUserId::new("shared")?),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("rate-tuning")?,
        rate: UserRateLimit::new(Duration::from_secs(30))?,
    };
    assert!(matches!(
        repo.set_user_rate(&cmd).await?,
        UserRateOutcome::Changed(_)
    ));
    let before: String = sqlx::query_scalar("SELECT jsonb_build_object('jobs', (SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j), 'partitions', (SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p), 'rates', (SELECT jsonb_agg(r) FROM scheduler_user_rates r))::text").fetch_one(&f.pool).await?;
    let starts = PostgresAttemptStartRepository::new(f.pool.clone());
    for old in [&first, &second] {
        assert_eq!(
            starts.start(old).await?,
            AttemptStartOutcome::Blocked(AttemptStartBlock::PolicyChanged)
        );
    }
    assert_eq!(sqlx::query_scalar::<_, String>("SELECT jsonb_build_object('jobs', (SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j), 'partitions', (SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p), 'rates', (SELECT jsonb_agg(r) FROM scheduler_user_rates r))::text").fetch_one(&f.pool).await?, before);
    let declines = PostgresDeclineRepository::new(f.pool.clone());
    assert!(matches!(
        declines.decline(&first).await?,
        DeclineOutcome::Declined { .. }
    ));
    assert!(matches!(
        declines.decline(&second).await?,
        DeclineOutcome::Declined { .. }
    ));
    let first = claim(&f, "one", "shared").await?;
    let second = claim(&f, "two", "shared").await?;
    let (one, two) = tokio::join!(starts.start(&first), starts.start(&second));
    let results = [one?, two?];
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, AttemptStartOutcome::Started(_)))
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, AttemptStartOutcome::Blocked(AttemptStartBlock::UserRate)))
            .count(),
        1
    );
    let stored = repo.user_rate(&cmd.key).await?.unwrap();
    assert_eq!(stored.version, 2);
    assert_eq!(
        stored
            .next_slot_at
            .unwrap()
            .duration_since(stored.last_authorized_start_at.unwrap())?,
        Duration::from_secs(30)
    );
    let inspection = PostgresInspectionRepository::new(f.pool.clone());
    for provider in ["one", "two"] {
        let observed = inspection
            .queue_dispatch(&key(provider), &EffectiveUserId::new("shared")?)
            .await?
            .unwrap();
        assert!(
            !observed
                .blockers
                .contains(&QueueDispatchBlock::UserRatePolicyMismatch)
        );
        assert!(observed.blockers.contains(&QueueDispatchBlock::UserRate));
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scheduler_audit WHERE action = 'user-rate-changed'"
        )
        .fetch_one(&f.pool)
        .await?,
        1
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn initial_shared_interval_conflicts_refuse_claims_until_an_explicit_policy_update()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ActorId, ClaimError, EffectiveUserId, ErrorCode, UserRateCommand, UserRateLimit,
        UserRateRepository, UserRateScope,
    };
    use wdrr_scheduler_postgres::PostgresUserRateRepository;
    for (scope, scope_name, tenant, provider) in [
        (UserRateScope::ProviderOnly, "provider", "tenant", "one"),
        (UserRateScope::TenantGlobal, "tenant", "tenant", ""),
        (UserRateScope::NamespaceGlobal, "namespace", "", ""),
    ] {
        let f = PostgresFixture::start().await?;
        migrate_postgres(&f.pool).await?;
        seed(&f, "one", "user").await?;
        sqlx::query("UPDATE scheduler_partitions SET user_rate_scope = $1")
            .bind(scope_name)
            .execute(&f.pool)
            .await?;
        sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us) VALUES ($1, 'sample', $2, $3, 'user', 2000000)").bind(scope_name).bind(tenant).bind(provider).execute(&f.pool).await?;
        let error = claim(&f, "one", "user").await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClaimError>(),
            Some(&ClaimError::InvalidLimits)
        );
        let cmd = UserRateCommand {
            key: scope.key(&key("one"), &EffectiveUserId::new("user")?),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("explicit-policy")?,
            rate: UserRateLimit::new(Duration::from_secs(3))?,
        };
        PostgresUserRateRepository::new(f.pool.clone())
            .set_user_rate(&cmd)
            .await?;
        let current = claim(&f, "one", "user").await?;
        assert!(matches!(
            PostgresAttemptStartRepository::new(f.pool.clone())
                .start(&current)
                .await?,
            AttemptStartOutcome::Started(_)
        ));
        assert!(sqlx::query_scalar::<_, bool>("SELECT next_allowed_at - last_start_at = interval '3 seconds' AND policy_version = 2 FROM scheduler_user_rates").fetch_one(&f.pool).await?);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn user_policy_retry_reloads_a_real_committed_start_during_backoff()
-> Result<(), Box<dyn std::error::Error>> {
    use std::sync::{Arc, atomic::Ordering};
    use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
    use wdrr_scheduler_core::{
        ActorId, EffectiveUserId, ErrorCode, UserRateCommand, UserRateInspectionRepository,
        UserRateLimit, UserRateOutcome, UserRateRepository, UserRateScope,
    };
    use wdrr_scheduler_postgres::PostgresUserRateRepository;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f, "one", "user").await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us) VALUES ('tenant', 'sample', 'tenant', '', 'user', 1000000)").execute(&f.pool).await?;
    let ready = claim(&f, "one", "user").await?;
    inject(&f, "audit", "40P01", 1).await?;
    let before = snapshot(&f).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresUserRateRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_secs(2)),
    );
    let cmd = UserRateCommand {
        key: UserRateScope::TenantGlobal.key(&key("one"), &EffectiveUserId::new("user")?),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("rate-tuning")?,
        rate: UserRateLimit::new(Duration::from_secs(30))?,
    };
    let mut attempt = repo.set_user_rate(&cmd);
    tokio::select! { result = &mut attempt => panic!("unexpected result: {result:?}"), _ = samples.sampled.notified() => {} }
    assert_eq!(snapshot(&f).await?, before);
    assert!(matches!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&ready)
            .await?,
        AttemptStartOutcome::Started(_)
    ));
    let actual = repo.user_rate(&cmd.key).await?.unwrap();
    assert_eq!(actual.version, 1);
    let anchor = actual.last_authorized_start_at.unwrap();
    let retained: String = sqlx::query_scalar("SELECT jsonb_build_object('jobs', (SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j), 'partitions', (SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p), 'queues', (SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q), 'outbox', (SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await?;
    let UserRateOutcome::Changed(updated) = attempt.await? else {
        panic!("expected change after real start");
    };
    assert_eq!(updated.version, 2);
    assert_eq!(updated.last_authorized_start_at, Some(anchor));
    assert_eq!(
        updated.next_slot_at.unwrap().duration_since(anchor)?,
        Duration::from_secs(30)
    );
    assert_eq!(sqlx::query_scalar::<_, String>("SELECT jsonb_build_object('jobs', (SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j), 'partitions', (SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p), 'queues', (SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q), 'outbox', (SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await?, retained);
    let audited: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>, i64) = sqlx::query_as("SELECT user_rate_last_start_at, previous_user_next_slot_at, previous_user_rate_version FROM scheduler_audit WHERE action = 'user-rate-changed'").fetch_one(&f.pool).await?;
    assert_eq!(
        audited,
        (anchor.into(), actual.next_slot_at.unwrap().into(), 1)
    );
    assert_eq!(calls(&f).await?, 2);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn either_rate_write_can_exhaust_attempt_authorization()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    sqlx::raw_sql(
        "CREATE SEQUENCE delayed_writes;
        CREATE FUNCTION slow_charge() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('delayed_writes'); PERFORM pg_sleep(0.5); RETURN NEW; END $$;
        CREATE TRIGGER delay_provider AFTER UPDATE OF provider_next_slot_at ON scheduler_partitions
        FOR EACH ROW WHEN (NEW.provider='provider-delay') EXECUTE FUNCTION slow_charge();
        CREATE TRIGGER delay_user AFTER UPDATE OF next_allowed_at ON scheduler_user_rates
        FOR EACH ROW WHEN (NEW.effective_user='user-delay') EXECUTE FUNCTION slow_charge();",
    )
    .execute(&fixture.pool)
    .await?;
    for (i, name) in ["provider-delay", "user-delay"].into_iter().enumerate() {
        seed(&fixture, name, name).await?;
        let mut job = claim(&fixture, name, name).await?;
        let expiry:chrono::DateTime<chrono::Utc>=sqlx::query_scalar("UPDATE scheduler_jobs SET handoff_expires_at=clock_timestamp()+interval '250 milliseconds' WHERE provider=$1 RETURNING handoff_expires_at")
            .bind(name).fetch_one(&fixture.pool).await?;
        job.handoff_expires_at = expiry.into();
        assert_eq!(
            starts.start(&job).await?,
            AttemptStartOutcome::Blocked(AttemptStartBlock::HandoffExpired)
        );
        let writes: i64 = sqlx::query_scalar("SELECT last_value FROM delayed_writes")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(writes, i as i64 + 1);
        let intact:bool=sqlx::query_scalar("SELECT previous_attempts=0 AND attempt_started_at IS NULL \
            AND in_flight=1 AND unstarted=1 AND provider_next_slot_at IS NULL AND provider_last_start_at IS NULL \
            AND NOT EXISTS (SELECT FROM scheduler_user_rates) FROM scheduler_partitions JOIN scheduler_jobs USING(provider) WHERE provider=$1")
            .bind(name).fetch_one(&fixture.pool).await?;
        assert!(intact);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unexportable_slots_roll_back_before_either_rate_charge()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let starts = PostgresAttemptStartRepository::new(fixture.pool.clone());
    // Any premature charge would produce a storage error instead of the
    // range error, even if subsequently rolled back.
    sqlx::raw_sql(
        "CREATE FUNCTION reject_charge() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'unexpected charge'; END $$;
         CREATE TRIGGER reject_provider BEFORE UPDATE OF provider_next_slot_at ON scheduler_partitions
         FOR EACH ROW EXECUTE FUNCTION reject_charge();
         CREATE TRIGGER reject_user BEFORE UPDATE OF next_allowed_at ON scheduler_user_rates
         FOR EACH ROW EXECUTE FUNCTION reject_charge();",
    )
    .execute(&fixture.pool)
    .await?;
    let huge = 300_000_000_000_000_000_i64;
    for (name, provider, user) in [("provider-range", huge, 1), ("user-range", 1, huge)] {
        seed(&fixture, name, name).await?;
        sqlx::query(
            "UPDATE scheduler_partitions SET provider_start_interval_us = $2, \
             user_start_interval_us = $3 WHERE provider = $1",
        )
        .bind(name)
        .bind(provider)
        .bind(user)
        .execute(&fixture.pool)
        .await?;
        let job = claim(&fixture, name, name).await?;
        assert_eq!(
            starts.start(&job).await,
            Err(AttemptStartError::RateSlotOutOfRange)
        );
        let intact: bool = sqlx::query_scalar(
            "SELECT state = 'leased' AND lease_token = $2 AND previous_attempts = 0 \
             AND attempt_started_at IS NULL AND in_flight = 1 AND unstarted = 1 \
             AND provider_next_slot_at IS NULL AND provider_last_start_at IS NULL \
             AND NOT EXISTS (SELECT FROM scheduler_user_rates) \
             FROM scheduler_partitions JOIN scheduler_jobs USING (provider) WHERE provider = $1",
        )
        .bind(name)
        .bind(job.lease_token.as_str())
        .fetch_one(&fixture.pool)
        .await?;
        assert!(intact);
    }
    Ok(())
}
