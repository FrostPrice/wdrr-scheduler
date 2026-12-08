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
use support::{
    postgres::PostgresFixture,
    recovery_retry::{cancellation, event, fixture, inject_second, one, totals},
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Exhausted,
    Window,
    Deadline,
    Cancellation,
}
impl Kind {
    fn state(self) -> &'static str {
        match self {
            Self::Exhausted | Self::Window => "failed",
            Self::Deadline => "expired",
            Self::Cancellation => "cancelled",
        }
    }
    fn action(self) -> &'static str {
        match self {
            Self::Exhausted => "exhausted_lease_failed",
            Self::Window => "insufficient_retry_window_failed",
            Self::Deadline => "leased_job_expired",
            Self::Cancellation => "leased_job_cancelled",
        }
    }
}
const KINDS: [Kind; 4] = [
    Kind::Exhausted,
    Kind::Window,
    Kind::Deadline,
    Kind::Cancellation,
];
async fn prepared(
    kind: Kind,
    started: bool,
    second: bool,
) -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = fixture(started, second).await?;
    let sql = match kind {
        Kind::Exhausted => "UPDATE scheduler_jobs SET previous_attempts=2 WHERE state='leased'",
        Kind::Window => {
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '1 hour' WHERE state='leased'"
        }
        Kind::Deadline => {
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '30 seconds' WHERE state='leased'"
        }
        Kind::Cancellation => {
            "UPDATE scheduler_jobs SET cancellation_requested=true WHERE state='leased'"
        }
    };
    sqlx::query(sql).execute(&f.pool).await?;
    Ok(f)
}
async fn recover(
    f: &PostgresFixture,
    kind: Kind,
    retry: Option<TransactionRetryPolicy>,
    limit: NonZeroU16,
    limits: OutboxLimits,
) -> Result<Vec<JobId>, String> {
    macro_rules! repo {
        ($ty:ty) => {
            match retry {
                Some(p) => <$ty>::with_transaction_retry(f.pool.clone(), p),
                None => <$ty>::new(f.pool.clone()),
            }
        };
    }
    let evt = event();
    let budget = RetryPolicy::new(2).unwrap();
    match kind {
        Kind::Exhausted => repo!(PostgresExhaustedLeaseRecoveryRepository)
            .fail_exhausted(limit, budget, &evt, limits)
            .await
            .map(|b| b.failed.into_iter().map(|j| j.job_id).collect())
            .map_err(|e| format!("{e:?}")),
        Kind::Window => repo!(PostgresInsufficientWindowRecoveryRepository)
            .fail_insufficient_window(limit, budget, Duration::from_secs(7200), &evt, limits)
            .await
            .map(|b| b.failed.into_iter().map(|j| j.job_id).collect())
            .map_err(|e| format!("{e:?}")),
        Kind::Deadline => repo!(PostgresLeasedExpiryRepository)
            .expire_due(limit, &evt, limits)
            .await
            .map(|b| b.expired.into_iter().map(|j| j.job_id).collect())
            .map_err(|e| format!("{e:?}")),
        Kind::Cancellation => repo!(PostgresLeasedCancellationRecoveryRepository)
            .recover_requested(limit, &evt, limits)
            .await
            .map(|b| b.cancelled.into_iter().map(|j| j.job_id).collect())
            .map_err(|e| format!("{e:?}")),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_recovery_abort_retries_commit_one_event_audit_fifo_and_capacity_release()
-> Result<(), Box<dyn std::error::Error>> {
    for (kind, started) in [
        (Kind::Exhausted, true),
        (Kind::Window, true),
        (Kind::Deadline, true),
        (Kind::Deadline, false),
        (Kind::Cancellation, true),
        (Kind::Cancellation, false),
    ] {
        let f = prepared(kind, started, false).await?;
        inject(
            &f,
            if started { "audit" } else { "outbox" },
            if started { "40001" } else { "40P01" },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        assert_eq!(
            recover(
                &f,
                kind,
                Some(policy(samples.clone(), 3, Duration::from_millis(1))),
                one(),
                OutboxLimits::new(2)?
            )
            .await?,
            vec![JobId::new("job-a")?]
        );
        assert_eq!(totals(&f).await?, (1, 0, 0, 1, 1, 1));
        let job:(String,Option<String>,Option<chrono::DateTime<chrono::Utc>>,i64)=sqlx::query_as("SELECT state,lease_token,attempt_started_at,transition_version FROM scheduler_jobs WHERE job_id='job-a'").fetch_one(&f.pool).await?;
        assert_eq!(job, (kind.state().into(), None, None, 1));
        let queue: (Option<i64>, i64, i64, bool) = sqlx::query_as(
            "SELECT head_sequence,pending_count,deficit,visit_funded FROM scheduler_user_queues",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(queue, (Some(2), 1, 0, false));
        let outbox: (Vec<u8>, String, i64) =
            sqlx::query_as("SELECT body,event_type,transition_version FROM scheduler_outbox")
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(
            outbox,
            (event().body, event().event_type.as_str().into(), 1)
        );
        let audit: String = sqlx::query_scalar("SELECT action FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(audit, kind.action());
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert!(
            recover(
                &f,
                kind,
                Some(policy(samples.clone(), 3, Duration::from_millis(1))),
                one(),
                OutboxLimits::new(2)?
            )
            .await?
            .is_empty()
        );
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_recovery_exhaustion_nonretryable_legacy_and_domain_errors_preserve_full_state()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for (state, configured, count, sampled) in [
            ("40P01", true, 2, 1),
            ("23505", true, 1, 0),
            ("40001", false, 1, 0),
        ] {
            let f = prepared(kind, true, false).await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let retry = if configured {
                Some(policy(samples.clone(), 2, Duration::from_millis(1)))
            } else {
                None
            };
            let before = snapshot(&f).await?;
            assert_eq!(
                recover(&f, kind, retry, one(), OutboxLimits::new(2)?).await,
                Err("Unavailable".into())
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
        }
        let f = prepared(kind, true, false).await?;
        let samples = Arc::new(Samples::default());
        let before = snapshot(&f).await?;
        assert_eq!(
            recover(
                &f,
                kind,
                Some(policy(samples.clone(), 2, Duration::from_millis(1))),
                one(),
                OutboxLimits::new(1)?
            )
            .await,
            Err("BodyTooLarge".into())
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
            recover(
                &f,
                kind,
                Some(policy(samples.clone(), 2, Duration::from_millis(1))),
                one(),
                OutboxLimits::new(2)?
            )
            .await,
            Err("VersionExhausted".into())
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_recovery_backoff_revalidates_reason_authority_and_competing_commits()
-> Result<(), Box<dyn std::error::Error>> {
    for (kind, race) in [
        (Kind::Exhausted, "cancel"),
        (Kind::Exhausted, "deadline"),
        (Kind::Exhausted, "token"),
        (Kind::Window, "deadline"),
        (Kind::Window, "lease"),
        (Kind::Window, "window_extended"),
        (Kind::Deadline, "competing"),
        (Kind::Deadline, "not_due"),
        (Kind::Cancellation, "competing"),
        (Kind::Cancellation, "token"),
        (Kind::Cancellation, "lease"),
        (Kind::Cancellation, "drop"),
    ] {
        let f = prepared(kind, true, false).await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let mut future = Box::pin(recover(
            &f,
            kind,
            Some(policy(samples.clone(), 2, Duration::from_millis(500))),
            one(),
            OutboxLimits::new(2)?,
        ));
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
                    recover(&f, kind, None, one(), OutboxLimits::new(2)?)
                        .await?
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
            // Fixture controls change time/token state to exercise revalidation;
            // no production claim, renewal or deadline extension is implied.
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
            "deadline" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            "window_extended" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '3 hours' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            "not_due" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '1 hour' WHERE job_id='job-a'").execute(&f.pool).await?;
            }
            _ => unreachable!(),
        }
        let committed = snapshot(&f).await?;
        assert!(future.await?.is_empty(), "{kind:?} {race}");
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_recovery_second_candidate_exhaustion_preserves_first_terminal_commit()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        let f = prepared(kind, true, true).await?;
        inject_second(&f).await?;
        let samples = Arc::new(Samples::default());
        let mut future = Box::pin(recover(
            &f,
            kind,
            Some(policy(samples.clone(), 2, Duration::from_millis(500))),
            NonZeroU16::new(2).unwrap(),
            OutboxLimits::new(2)?,
        ));
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        assert_eq!(totals(&f).await?, (3, 1, 0, 3, 1, 1));
        let first: String =
            sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id='job-a'")
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(first, kind.state());
        let committed = snapshot(&f).await?;
        assert_eq!(future.await, Err("Unavailable".into()));
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(calls(&f).await?, 2);
    }
    Ok(())
}
