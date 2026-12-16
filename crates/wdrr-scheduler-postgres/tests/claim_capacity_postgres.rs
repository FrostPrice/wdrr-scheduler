mod support {
    pub mod postgres;
}
use std::{
    num::{NonZeroU16, NonZeroU32},
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn cap(value: u32) -> UnstartedCapacityCommand {
    UnstartedCapacityCommand {
        partition: key(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("handoff-tuning").unwrap(),
        max_unstarted: NonZeroU32::new(value).unwrap(),
    }
}
async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 3, 2)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for name in ["a", "b", "c"] {
        admission
            .admit(&NewJob {
                id: JobId::new(name)?,
                partition: key(),
                effective_user: EffectiveUserId::new(name)?,
                original_user: None,
                application_reference: ApplicationReferenceId::new("request")?,
                cost: JobCost::new(1)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![],
                },
                expires_at: SystemTime::now() + Duration::from_secs(3600),
            })
            .await?;
    }
    Ok(())
}
async fn claim_next(
    fixture: &PostgresFixture,
    local_cap: u32,
    token: &str,
) -> Result<ClaimOutcome, Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        local_cap,
        Duration::from_secs(10),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 3)?,
        timing,
    )?;
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&partition, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let candidate = match PostgresRingPreparationRepository::new(fixture.pool.clone())
        .prepare(
            &partition,
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    {
        RingPreparationOutcome::Candidate(c) => c,
        other => panic!("unexpected preparation: {other:?}"),
    };
    Ok(PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &partition,
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new(token)?,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?)
}
fn claimed(outcome: ClaimOutcome) -> Box<ClaimedJob> {
    match outcome {
        ClaimOutcome::Claimed(claim) => claim,
        other => panic!("unexpected claim: {other:?}"),
    }
}
async fn start(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
) -> Result<StartedAttempt, Box<dyn std::error::Error>> {
    match PostgresAttemptStartRepository::new(fixture.pool.clone())
        .start(claim)
        .await?
    {
        AttemptStartOutcome::Started(attempt) => Ok(*attempt),
        other => panic!("unexpected start: {other:?}"),
    }
}
async fn finish(
    fixture: &PostgresFixture,
    attempt: &StartedAttempt,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(matches!(
        PostgresTerminalCompletionRepository::new(fixture.pool.clone())
            .complete_success(
                attempt,
                &SuccessEvent {
                    event_type: EventType::new("job.succeeded")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![]
                },
                OutboxLimits::new(16)?
            )
            .await?,
        SuccessCompletionOutcome::Completed { .. }
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn decreased_cap_applies_to_old_callers_and_enables_lower_concurrency()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let controls = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
    let first = claimed(claim_next(&fixture, 2, "first").await?);
    assert!(matches!(
        controls.set_unstarted_capacity(&cap(1)).await?,
        UnstartedCapacityOutcome::Changed(_)
    ));
    assert_eq!(
        claim_next(&fixture, 2, "blocked").await?,
        ClaimOutcome::CapacityUnavailable
    );
    let first = start(&fixture, &first).await?;
    assert!(matches!(
        PostgresProviderConcurrencyRepository::new(fixture.pool.clone())
            .set_concurrency(&ProviderConcurrencyCommand {
                partition: key(),
                actor: ActorId::new("operator")?,
                reason: ErrorCode::new("capacity-tuning")?,
                max_in_flight: NonZeroU32::new(1).unwrap()
            })
            .await?,
        ProviderConcurrencyOutcome::Changed(_)
    ));
    assert_eq!(
        claim_next(&fixture, 2, "still-blocked").await?,
        ClaimOutcome::CapacityUnavailable
    );
    finish(&fixture, &first).await?;
    // The original caller config can continue safely after both durable changes.
    let second = claimed(claim_next(&fixture, 2, "second").await?);
    let second = start(&fixture, &second).await?;
    finish(&fixture, &second).await?;
    let third = claimed(claim_next(&fixture, 2, "third").await?);
    let third = start(&fixture, &third).await?;
    finish(&fixture, &third).await?;
    let counters: (i64, i32, i32, i64, i64) = sqlx::query_as("SELECT pending_count, in_flight, unstarted, (SELECT pending_count FROM scheduler_capacity), (SELECT count(*) FROM scheduler_outbox) FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (0, 0, 0, 0, 3));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn busy_decrease_preserves_handoffs_until_start_and_decline()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let controls = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
    let first = claimed(claim_next(&fixture, 2, "first").await?);
    let second = claimed(claim_next(&fixture, 2, "second").await?);
    assert_eq!(
        controls.set_unstarted_capacity(&cap(1)).await?,
        UnstartedCapacityOutcome::BelowCurrentReservations { unstarted: 2 }
    );
    let first = start(&fixture, &first).await?;
    assert!(matches!(
        controls.set_unstarted_capacity(&cap(1)).await?,
        UnstartedCapacityOutcome::Changed(_)
    ));
    assert_eq!(
        claim_next(&fixture, 2, "blocked").await?,
        ClaimOutcome::CapacityUnavailable
    );
    assert_eq!(
        PostgresDeclineRepository::new(fixture.pool.clone())
            .decline(&second)
            .await?,
        DeclineOutcome::Declined {
            truncated_credit: 0
        }
    );
    let next = claimed(claim_next(&fixture, 2, "next").await?);
    assert_ne!(next.lease_token, second.lease_token);
    let next = start(&fixture, &next).await?;
    finish(&fixture, &next).await?;
    finish(&fixture, &first).await?;
    let snapshot = controls.unstarted_capacity(&key()).await?.unwrap();
    assert_eq!(
        (snapshot.unstarted, snapshot.in_flight, snapshot.version),
        (0, 0, 2)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn increased_stored_cap_retains_smaller_caller_bound_on_shared_count()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let controls = PostgresUnstartedCapacityRepository::new(fixture.pool.clone());
    controls.set_unstarted_capacity(&cap(3)).await?;
    let first = claimed(claim_next(&fixture, 1, "first").await?);
    assert_eq!(
        claim_next(&fixture, 1, "local-block").await?,
        ClaimOutcome::CapacityUnavailable
    );
    let second = claimed(claim_next(&fixture, 3, "second").await?);
    // A different ready worker still observes the shared count through its cap.
    assert_eq!(
        claim_next(&fixture, 2, "shared-block").await?,
        ClaimOutcome::CapacityUnavailable
    );
    let third = claimed(claim_next(&fixture, 3, "third").await?);
    let counters: (i32, i32, bool, bool) = sqlx::query_as("SELECT in_flight, unstarted, provider_next_slot_at IS NULL, NOT EXISTS (SELECT 1 FROM scheduler_jobs WHERE attempt_started_at IS NOT NULL OR previous_attempts <> 0) FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (3, 3, true, true));
    for claim in [first, second, third] {
        assert_eq!(
            PostgresDeclineRepository::new(fixture.pool.clone())
                .decline(&claim)
                .await?,
            DeclineOutcome::Declined {
                truncated_credit: 0
            }
        );
    }
    let snapshot = controls.unstarted_capacity(&key()).await?.unwrap();
    assert_eq!(
        (snapshot.unstarted, snapshot.in_flight, snapshot.version),
        (0, 0, 2)
    );
    Ok(())
}
