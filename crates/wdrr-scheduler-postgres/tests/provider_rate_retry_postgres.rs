mod support {
    pub mod control_retry;
    pub mod postgres;
    pub mod provider_retry;
    pub mod transaction_retry;
}
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::{
    control_retry::{actor, fixture, key, reason},
    postgres::PostgresFixture,
    provider_retry::preserved,
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
const FIELDS: &[&str] = &[
    "provider_start_interval_us",
    "provider_rate_version",
    "provider_next_slot_at",
];
fn command(seconds: u64) -> ProviderRateCommand {
    ProviderRateCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        rate: ProviderRateLimit::new(Duration::from_secs(seconds)).unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provider_rate_retry_keeps_anchor_and_committed_slot_with_one_version_and_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for seconds in [7200, 1800] {
        let f = fixture().await?;
        sqlx::query("UPDATE scheduler_partitions SET provider_start_interval_us=3600000000,provider_last_start_at=statement_timestamp()-interval '1 minute',provider_next_slot_at=statement_timestamp()+interval '59 minutes'").execute(&f.pool).await?;
        let repo = PostgresProviderRateRepository::new(f.pool.clone());
        let previous = repo.provider_rate(&key()).await?.unwrap();
        inject(
            &f,
            "audit",
            if seconds == 7200 { "40001" } else { "40P01" },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresProviderRateRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(1)),
        );
        let before = preserved(&f, FIELDS).await?;
        let ProviderRateOutcome::Changed(current) =
            repo.set_provider_rate(&command(seconds)).await?
        else {
            panic!("expected change")
        };
        assert_eq!(current.version, 2);
        assert_eq!(
            current.last_authorized_start_at,
            previous.last_authorized_start_at
        );
        assert_eq!(
            current.next_slot_at,
            Some(
                previous
                    .next_slot_at
                    .unwrap()
                    .max(previous.last_authorized_start_at.unwrap() + Duration::from_secs(seconds))
            )
        );
        assert_eq!(preserved(&f, FIELDS).await?, before);
        assert_eq!(repo.provider_rate(&key()).await?, Some(current.clone()));
        let audit:(i64,i64,i64,i64,String,String)=sqlx::query_as("SELECT previous_provider_interval_us,corrected_provider_interval_us,previous_provider_rate_version,corrected_provider_rate_version,actor,reason FROM scheduler_audit").fetch_one(&f.pool).await?;
        assert_eq!(
            audit,
            (
                3_600_000_000,
                (seconds * 1_000_000) as i64,
                1,
                2,
                "operator".into(),
                "maintenance".into()
            )
        );
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert_eq!(
            repo.set_provider_rate(&command(seconds)).await?,
            ProviderRateOutcome::AlreadyInRequestedState(current)
        );
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provider_rate_retry_uses_fresh_database_time_without_inventing_a_start()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at=NULL")
        .execute(&f.pool)
        .await?;
    inject(&f, "audit", "40001", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresProviderRateRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let cmd = command(2);
    let mut future = repo.set_provider_rate(&cmd);
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    let during: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&f.pool)
        .await?;
    let ProviderRateOutcome::Changed(current) = future.await? else {
        panic!("expected change")
    };
    let after: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&f.pool)
        .await?;
    let next: chrono::DateTime<chrono::Utc> = current.next_slot_at.unwrap().into();
    assert!(next >= during && next <= after);
    assert_eq!(current.last_authorized_start_at, None);
    assert_eq!(current.version, 2);
    assert_eq!(calls(&f).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provider_rate_retry_exhaustion_nonretryable_legacy_and_domain_errors_preserve_policy()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, configured, count, sampled) in [
        ("40001", true, 2, 1),
        ("23505", true, 1, 0),
        ("40P01", false, 1, 0),
    ] {
        let f = fixture().await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repo = if configured {
            PostgresProviderRateRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(1)),
            )
        } else {
            PostgresProviderRateRepository::new(f.pool.clone())
        };
        let before = snapshot(&f).await?;
        assert_eq!(
            repo.set_provider_rate(&command(2)).await,
            Err(ProviderRateError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, count);
        assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
    }
    let f = fixture().await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresProviderRateRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let mut missing = command(2);
    missing.partition.provider = ProviderId::new("absent")?;
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.set_provider_rate(&missing).await?,
        ProviderRateOutcome::NotFound
    );
    let mut invalid = command(2);
    invalid.rate = ProviderRateLimit::new(Duration::from_micros(i64::MAX as u64))?;
    assert_eq!(
        repo.set_provider_rate(&invalid).await,
        Err(ProviderRateError::InvalidInterval)
    );
    assert_eq!(snapshot(&f).await?, before);
    sqlx::query("UPDATE scheduler_partitions SET provider_rate_version=9223372036854775807")
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.set_provider_rate(&command(2)).await,
        Err(ProviderRateError::VersionExhausted)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

async fn start_claim(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let (expires,lease,handoff):(chrono::DateTime<chrono::Utc>,chrono::DateTime<chrono::Utc>,chrono::DateTime<chrono::Utc>)=sqlx::query_as("SELECT expires_at,lease_expires_at,handoff_expires_at FROM scheduler_jobs WHERE job_id='job-a'").fetch_one(&f.pool).await?;
    let claim = ClaimedJob {
        job: NewJob {
            id: JobId::new("job-a")?,
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new("request-a")?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: std::num::NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: expires.into(),
        },
        worker: WorkerId::new("worker")?,
        lease_token: LeaseToken::new("token")?,
        lease_expires_at: lease.into(),
        handoff_expires_at: handoff.into(),
        previous_attempts: 0,
    };
    assert!(matches!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&claim)
            .await?,
        AttemptStartOutcome::Started(_)
    ));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provider_rate_backoff_drop_competing_setters_start_and_exhausted_version_revalidate()
-> Result<(), Box<dyn std::error::Error>> {
    for race in ["drop", "same", "different", "start", "exhausted"] {
        let f = fixture().await?;
        if race == "start" {
            sqlx::raw_sql("UPDATE scheduler_partitions SET provider_next_slot_at=NULL; UPDATE scheduler_user_rates SET next_allowed_at=NULL; UPDATE scheduler_jobs SET start_budget_us=1000000,claim_rate_scope='provider',claim_rate_policy_version=1 WHERE job_id='job-a'").execute(&f.pool).await?;
        }
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresProviderRateRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(500)),
        );
        let cmd = command(3600);
        let before = snapshot(&f).await?;
        let mut future = repo.set_provider_rate(&cmd);
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        assert_eq!(snapshot(&f).await?, before);
        match race {
            "drop" => {
                drop(future);
                tokio::time::sleep(Duration::from_millis(550)).await;
                assert_eq!(snapshot(&f).await?, before);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            "same" => {
                PostgresProviderRateRepository::new(f.pool.clone())
                    .set_provider_rate(&cmd)
                    .await?;
            }
            "different" => {
                PostgresProviderRateRepository::new(f.pool.clone())
                    .set_provider_rate(&command(7200))
                    .await?;
            }
            "start" => {
                start_claim(&f).await?;
            }
            "exhausted" => {
                sqlx::query(
                    "UPDATE scheduler_partitions SET provider_rate_version=9223372036854775807",
                )
                .execute(&f.pool)
                .await?;
            }
            _ => unreachable!(),
        }
        let committed = snapshot(&f).await?;
        let protected = preserved(&f, FIELDS).await?;
        let result = future.await;
        assert_eq!(preserved(&f, FIELDS).await?, protected);
        match race {
            "same" => {
                assert!(matches!(
                    result?,
                    ProviderRateOutcome::AlreadyInRequestedState(_)
                ));
                assert_eq!(snapshot(&f).await?, committed);
            }
            "exhausted" => {
                assert_eq!(result, Err(ProviderRateError::VersionExhausted));
                assert_eq!(snapshot(&f).await?, committed);
            }
            "different" => {
                let ProviderRateOutcome::Changed(current) = result? else {
                    panic!("expected change")
                };
                assert_eq!(current.version, 3);
                let audits:Vec<(i64,i64,i64,i64)>=sqlx::query_as("SELECT previous_provider_interval_us,corrected_provider_interval_us,previous_provider_rate_version,corrected_provider_rate_version FROM scheduler_audit ORDER BY audit_id").fetch_all(&f.pool).await?;
                assert_eq!(
                    audits,
                    vec![
                        (1, 7_200_000_000, 1, 2),
                        (7_200_000_000, 3_600_000_000, 2, 3)
                    ]
                );
            }
            "start" => {
                let ProviderRateOutcome::Changed(current) = result? else {
                    panic!("expected change")
                };
                let anchor = current.last_authorized_start_at.unwrap();
                assert_eq!(
                    current.next_slot_at,
                    Some(anchor + Duration::from_secs(3600))
                );
                assert_eq!(current.version, 2);
                let attempts: i32 = sqlx::query_scalar(
                    "SELECT previous_attempts FROM scheduler_jobs WHERE job_id='job-a'",
                )
                .fetch_one(&f.pool)
                .await?;
                assert_eq!(attempts, 1);
            }
            _ => unreachable!(),
        }
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
