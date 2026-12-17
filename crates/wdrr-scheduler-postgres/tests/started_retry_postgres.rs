mod support {
    pub mod postgres;
    pub mod recovery_retry;
    pub mod transaction_retry;
}
use std::{
    num::NonZeroU16,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

use support::recovery_retry::{cancellation, event, fixture, inject_second, one, totals};
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn started_retry_abort_recomputes_readiness_without_changing_fifo_credit_or_rates()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture(true, false).await?;
    inject(&f, "audit", "40P01", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresStartedLeaseRecoveryRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let unchanged_sql = "SELECT jsonb_build_object('queues',(SELECT jsonb_agg(q) FROM scheduler_user_queues q),'rates',(SELECT jsonb_agg(r) FROM scheduler_user_rates r),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c))::text";
    let before: String = sqlx::query_scalar(unchanged_sql).fetch_one(&f.pool).await?;
    let mut future = repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2));
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    let during: i64 =
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(future.await?.retried, vec![JobId::new("job-a")?]);
    let (ready,after):(i64,i64)=sqlx::query_as("SELECT (extract(epoch FROM ready_at)*1000000)::bigint,(extract(epoch FROM clock_timestamp())*1000000)::bigint FROM scheduler_jobs WHERE job_id='job-a'").fetch_one(&f.pool).await?;
    assert!(ready >= during + 2_000_000 && ready <= after + 2_000_000);
    assert_eq!(
        sqlx::query_scalar::<_, String>(unchanged_sql)
            .fetch_one(&f.pool)
            .await?,
        before
    );
    let job:(String,Option<String>,i32,i64)=sqlx::query_as("SELECT state,lease_token,previous_attempts,transition_version FROM scheduler_jobs WHERE job_id='job-a'").fetch_one(&f.pool).await?;
    assert_eq!(job, ("retry_wait".into(), None, 1, 1));
    assert_eq!(totals(&f).await?, (2, 0, 0, 2, 0, 1));
    let audit: (String, String) = sqlx::query_as("SELECT actor,action FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audit, ("lease_reaper".into(), "started_lease_retry".into()));
    assert_eq!(calls(&f).await?, 2);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    let committed = snapshot(&f).await?;
    assert!(
        repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2))
            .await?
            .retried
            .is_empty()
    );
    assert_eq!(snapshot(&f).await?, committed);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn started_retry_exhaustion_nonretryable_legacy_and_domain_errors_preserve_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, configured, count, sampled) in [
        ("40001", true, 2, 1),
        ("23505", true, 1, 0),
        ("40P01", false, 1, 0),
    ] {
        let f = fixture(true, false).await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repo = if configured {
            PostgresStartedLeaseRecoveryRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(1)),
            )
        } else {
            PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
        };
        let before = snapshot(&f).await?;
        assert_eq!(
            repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2))
                .await,
            Err(StartedLeaseRecoveryError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, count);
        assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
    }
    let f = fixture(true, false).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresStartedLeaseRecoveryRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::ZERO)
            .await,
        Err(StartedLeaseRecoveryError::InvalidDelay)
    );
    assert!(
        repo.recover_expired(one(), RetryPolicy::new(1)?, Duration::from_secs(2))
            .await?
            .retried
            .is_empty()
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    sqlx::query(
        "UPDATE scheduler_jobs SET transition_version=9223372036854775807 WHERE job_id='job-a'",
    )
    .execute(&f.pool)
    .await?;
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2))
            .await,
        Err(StartedLeaseRecoveryError::VersionExhausted)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn started_retry_backoff_drop_and_changed_authority_preserve_competing_state()
-> Result<(), Box<dyn std::error::Error>> {
    for race in [
        "drop",
        "competing",
        "cancel",
        "token",
        "lease",
        "window",
        "deadline",
    ] {
        let f = fixture(true, false).await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresStartedLeaseRecoveryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(500)),
        );
        let mut future = repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2));
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        match race {
            "drop" => {
                let before = snapshot(&f).await?;
                drop(future);
                tokio::time::sleep(Duration::from_millis(550)).await;
                assert_eq!(snapshot(&f).await?, before);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            "competing" => {
                assert_eq!(
                    PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
                        .recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(2))
                        .await?
                        .retried
                        .len(),
                    1
                );
            }
            "cancel" => {
                assert_eq!(
                    PostgresCancellationRepository::new(f.pool.clone())
                        .cancel(&cancellation(), &event(), OutboxLimits::new(2)?)
                        .await?,
                    CancellationOutcome::Requested
                );
            }
            // Fixture controls change authority/timing; these are not public
            // renewal, replacement claim or deadline-extension commands.
            "token" => {
                sqlx::query(
                    "UPDATE scheduler_jobs SET lease_token='replacement' WHERE job_id='job-a'",
                )
                .execute(&f.pool)
                .await?;
            }
            "lease" => {
                sqlx::query("UPDATE scheduler_jobs SET lease_expires_at=clock_timestamp()+interval '1 minute' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            "window" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '1 second' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            "deadline" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            _ => unreachable!(),
        }
        let committed = snapshot(&f).await?;
        assert!(future.await?.retried.is_empty(), "{race}");
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn started_retry_later_candidate_exhaustion_keeps_the_first_commit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture(true, true).await?;
    inject_second(&f).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresStartedLeaseRecoveryRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let mut future = repo.recover_expired(
        NonZeroU16::new(2).unwrap(),
        RetryPolicy::new(2)?,
        Duration::from_secs(2),
    );
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    assert_eq!(totals(&f).await?, (4, 1, 0, 4, 0, 1));
    let committed = snapshot(&f).await?;
    assert_eq!(future.await, Err(StartedLeaseRecoveryError::Unavailable));
    assert_eq!(snapshot(&f).await?, committed);
    assert_eq!(calls(&f).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn recovery_preserves_the_last_transition_version_for_terminal_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture(true, false).await?;
    sqlx::query("UPDATE scheduler_jobs SET transition_version=$1 WHERE job_id='job-a'")
        .bind(i64::MAX - 1)
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await?;
    let repo = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone());
    assert_eq!(
        repo.recover_expired(one(), RetryPolicy::new(2)?, Duration::from_secs(1))
            .await,
        Err(StartedLeaseRecoveryError::VersionExhausted)
    );
    assert_eq!(snapshot(&f).await?, before);
    sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp() WHERE job_id='job-a'")
        .execute(&f.pool)
        .await?;
    let batch = PostgresLeasedExpiryRepository::new(f.pool.clone())
        .expire_due(one(), &event(), OutboxLimits::new(2)?)
        .await?;
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(batch.expired[0].transition_version.get(), i64::MAX as u64);
    Ok(())
}
