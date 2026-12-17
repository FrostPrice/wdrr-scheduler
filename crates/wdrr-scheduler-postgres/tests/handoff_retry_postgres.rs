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
async fn handoff_abort_retry_refunds_credit_and_releases_reservations_once()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let f = fixture(false, false).await?;
        inject(&f, "audit", state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresHandoffRecoveryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(1)),
        );
        let result = repo.recover_expired(one()).await?;
        assert_eq!(
            result.recovered,
            vec![RecoveredHandoff {
                job_id: JobId::new("job-a")?,
                truncated_credit: 0
            }]
        );
        assert_eq!(totals(&f).await?, (2, 0, 0, 2, 0, 1));
        let job:(String,Option<String>,i32,i64)=sqlx::query_as("SELECT state,lease_token,previous_attempts,transition_version FROM scheduler_jobs WHERE job_id='job-a'").fetch_one(&f.pool).await?;
        assert_eq!(job, ("pending".into(), None, 0, 1));
        let queue: (Option<i64>, i64, i64, bool) = sqlx::query_as(
            "SELECT head_sequence,pending_count,deficit,visit_funded FROM scheduler_user_queues",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(queue, (Some(1), 2, 1, false));
        let audit: (String, String) = sqlx::query_as("SELECT actor,action FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(audit, ("handoff_reaper".into(), "unstarted_decline".into()));
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert!(repo.recover_expired(one()).await?.recovered.is_empty());
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn handoff_retry_exhaustion_nonretryable_and_legacy_preserve_full_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, configured, count, sampled) in [
        ("40001", true, 2, 1),
        ("23505", true, 1, 0),
        ("40P01", false, 1, 0),
    ] {
        let f = fixture(false, false).await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repo = if configured {
            PostgresHandoffRecoveryRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(1)),
            )
        } else {
            PostgresHandoffRecoveryRepository::new(f.pool.clone())
        };
        let before = snapshot(&f).await?;
        assert_eq!(
            repo.recover_expired(one()).await,
            Err(HandoffRecoveryError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, count);
        assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn handoff_backoff_drop_and_changed_authority_do_not_release_again()
-> Result<(), Box<dyn std::error::Error>> {
    for race in [
        "drop",
        "competing",
        "cancel",
        "token",
        "started",
        "not_due",
        "deadline",
    ] {
        let f = fixture(false, false).await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresHandoffRecoveryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(500)),
        );
        let mut future = repo.recover_expired(one());
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"), r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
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
                    PostgresHandoffRecoveryRepository::new(f.pool.clone())
                        .recover_expired(one())
                        .await?
                        .recovered
                        .len(),
                    1
                );
            }
            "cancel" => {
                PostgresCancellationRepository::new(f.pool.clone())
                    .cancel(&cancellation(), &event(), OutboxLimits::new(2)?)
                    .await?;
            }
            // Fixture controls install competing durable marker/time/token state;
            // actual start/claim authorization has separate regression coverage.
            "token" => {
                sqlx::query(
                    "UPDATE scheduler_jobs SET lease_token='replacement' WHERE job_id='job-a'",
                )
                .execute(&f.pool)
                .await?;
            }
            "started" => {
                sqlx::raw_sql("BEGIN; UPDATE scheduler_jobs SET attempt_started_at=clock_timestamp(),previous_attempts=1 WHERE job_id='job-a'; UPDATE scheduler_partitions SET unstarted=0; COMMIT").execute(&f.pool).await?;
            }
            "not_due" => {
                sqlx::query("UPDATE scheduler_jobs SET handoff_expires_at=clock_timestamp()+interval '1 minute',lease_expires_at=clock_timestamp()+interval '2 minutes' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            "deadline" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            _ => unreachable!(),
        }
        let committed = snapshot(&f).await?;
        assert!(future.await?.recovered.is_empty(), "{race}");
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn handoff_later_candidate_exhaustion_keeps_the_first_commit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture(false, true).await?;
    inject_second(&f).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresHandoffRecoveryRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let mut future = repo.recover_expired(NonZeroU16::new(2).unwrap());
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    assert_eq!(totals(&f).await?, (4, 1, 1, 4, 0, 1));
    let committed = snapshot(&f).await?;
    assert_eq!(future.await, Err(HandoffRecoveryError::Unavailable));
    assert_eq!(snapshot(&f).await?, committed);
    assert_eq!(calls(&f).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn deadline_during_decline_audit_preserves_handoff_for_terminal_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    deadline_during_audit(false).await
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn deadline_during_retry_audit_preserves_started_lease_for_terminal_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    deadline_during_audit(true).await
}

async fn deadline_during_audit(started: bool) -> Result<(), Box<dyn std::error::Error>> {
    let f = fixture(started, false).await?;
    // A nontransactional sequence proves the candidate reached the audit
    // before the deadline. Wait only until that job's database deadline.
    sqlx::raw_sql(
        "CREATE SEQUENCE recovery_audit_attempt;
         CREATE FUNCTION wait_for_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE deadline timestamptz;
         BEGIN
           SELECT expires_at INTO deadline FROM scheduler_jobs WHERE job_id=NEW.job_id;
           IF deadline > clock_timestamp() THEN
               PERFORM nextval('recovery_audit_attempt');
               PERFORM pg_sleep_until(deadline);
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER delay_release AFTER INSERT ON scheduler_audit
         FOR EACH ROW WHEN (NEW.action IN ('unstarted_decline','started_lease_retry'))
         EXECUTE FUNCTION wait_for_deadline();
         UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '600 milliseconds'
         WHERE job_id='job-a';",
    )
    .execute(&f.pool)
    .await?;
    let before = snapshot(&f).await?;
    if started {
        let result = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
            .recover_expired(one(), RetryPolicy::new(2)?, Duration::from_millis(1))
            .await?;
        assert!(result.retried.is_empty());
    } else {
        let result = PostgresHandoffRecoveryRepository::new(f.pool.clone())
            .recover_expired(one())
            .await?;
        assert!(result.recovered.is_empty());
    }
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT is_called FROM recovery_audit_attempt")
            .fetch_one(&f.pool)
            .await?
    );
    assert_eq!(snapshot(&f).await?, before);
    let expired = PostgresLeasedExpiryRepository::new(f.pool.clone())
        .expire_due(one(), &event(), OutboxLimits::new(2)?)
        .await?;
    assert_eq!(expired.expired.len(), 1);
    assert_eq!(expired.expired[0].job_id.as_str(), "job-a");
    assert_eq!(totals(&f).await?, (1, 0, 0, 1, 1, 1));
    Ok(())
}
