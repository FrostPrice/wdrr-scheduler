mod support {
    pub mod control_retry;
    pub mod postgres;
    pub mod transaction_retry;
}
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::{
    control_retry::{actor, fixture, key, preserved, reason},
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
#[derive(Clone, Copy, Debug)]
enum Change {
    Pause(bool),
    Drain(bool),
}
#[derive(Debug, PartialEq)]
enum Observed {
    Changed,
    Already,
    Draining,
    Paused,
}
fn pause_command(paused: bool) -> PartitionPauseCommand {
    PartitionPauseCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        paused,
    }
}
fn drain_command(draining: bool) -> PartitionDrainCommand {
    PartitionDrainCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        draining,
    }
}
async fn run(
    f: &PostgresFixture,
    change: Change,
    retry: Option<TransactionRetryPolicy>,
) -> Result<Observed, PolicyControlError> {
    let repo = match retry {
        Some(p) => PostgresPartitionPauseRepository::with_transaction_retry(f.pool.clone(), p),
        None => PostgresPartitionPauseRepository::new(f.pool.clone()),
    };
    match change {
        Change::Pause(value) => repo
            .set_paused(&pause_command(value))
            .await
            .map(|r| match r {
                PartitionPauseOutcome::Changed => Observed::Changed,
                PartitionPauseOutcome::AlreadyInRequestedState => Observed::Already,
                PartitionPauseOutcome::Draining => Observed::Draining,
                PartitionPauseOutcome::NotFound => panic!("missing fixture partition"),
            }),
        Change::Drain(value) => repo
            .set_draining(&drain_command(value))
            .await
            .map(|r| match r {
                PartitionDrainOutcome::Changed => Observed::Changed,
                PartitionDrainOutcome::AlreadyInRequestedState => Observed::Already,
                PartitionDrainOutcome::Paused => Observed::Paused,
                PartitionDrainOutcome::NotFound => panic!("missing fixture partition"),
            }),
    }
}
async fn mode(f: &PostgresFixture, value: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_partitions SET mode=$1")
        .bind(value)
        .execute(&f.pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn mode_retry_commits_one_audit_with_current_before_after_and_preserves_live_work()
-> Result<(), Box<dyn std::error::Error>> {
    for (change, initial) in [
        (Change::Pause(true), "active"),
        (Change::Pause(false), "paused"),
        (Change::Drain(true), "active"),
        (Change::Drain(true), "paused"),
        (Change::Drain(false), "draining"),
    ] {
        let f = fixture().await?;
        mode(&f, initial).await?;
        inject(
            &f,
            "audit",
            if matches!(change, Change::Pause(_)) {
                "40001"
            } else {
                "40P01"
            },
            1,
        )
        .await?;
        let before = preserved(&f, true).await?;
        let samples = Arc::new(Samples::default());
        assert_eq!(
            run(
                &f,
                change,
                Some(policy(samples.clone(), 3, Duration::from_millis(1)))
            )
            .await?,
            Observed::Changed
        );
        assert_eq!(preserved(&f, true).await?, before);
        let current: String = sqlx::query_scalar("SELECT mode FROM scheduler_partitions")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(
            current,
            match change {
                Change::Pause(true) => "paused",
                Change::Drain(true) => "draining",
                _ => "active",
            }
        );
        let audit:(String,String,Option<String>,Option<String>,Option<String>,Option<String>)=sqlx::query_as("SELECT actor,reason,previous_partition_mode,corrected_partition_mode,previous_drain_mode,corrected_drain_mode FROM scheduler_audit").fetch_one(&f.pool).await?;
        assert_eq!((&*audit.0, &*audit.1), ("operator", "maintenance"));
        if matches!(change, Change::Pause(_)) {
            assert_eq!((audit.2, audit.3), (Some(initial.into()), Some(current)));
            assert_eq!((audit.4, audit.5), (None, None));
        } else {
            assert_eq!((audit.4, audit.5), (Some(initial.into()), Some(current)));
            assert_eq!((audit.2, audit.3), (None, None));
        }
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert_eq!(
            run(
                &f,
                change,
                Some(policy(samples.clone(), 3, Duration::from_millis(1)))
            )
            .await?,
            Observed::Already
        );
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn mode_retry_exhaustion_nonretryable_and_legacy_keep_original_state_and_no_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for change in [Change::Pause(true), Change::Drain(true)] {
        for (state, configured, count, sampled) in [
            ("40001", true, 2, 1),
            ("23505", true, 1, 0),
            ("40P01", false, 1, 0),
        ] {
            let f = fixture().await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let retry = if configured {
                Some(policy(samples.clone(), 2, Duration::from_millis(1)))
            } else {
                None
            };
            let before = snapshot(&f).await?;
            assert_eq!(
                run(&f, change, retry).await,
                Err(PolicyControlError::Unavailable)
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn mode_refusals_and_missing_partition_do_not_sample_or_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let samples = Arc::new(Samples::default());
    let retry = policy(samples.clone(), 3, Duration::from_millis(1));
    mode(&f, "draining").await?;
    let before = snapshot(&f).await?;
    for paused in [false, true] {
        assert_eq!(
            run(&f, Change::Pause(paused), Some(retry.clone())).await?,
            Observed::Draining
        );
    }
    assert_eq!(snapshot(&f).await?, before);
    mode(&f, "paused").await?;
    let before = snapshot(&f).await?;
    assert_eq!(
        run(&f, Change::Drain(false), Some(retry.clone())).await?,
        Observed::Paused
    );
    let repo = PostgresPartitionPauseRepository::with_transaction_retry(f.pool.clone(), retry);
    let mut p = pause_command(true);
    p.partition.provider = ProviderId::new("absent")?;
    let mut d = drain_command(true);
    d.partition.provider = ProviderId::new("absent")?;
    assert_eq!(repo.set_paused(&p).await?, PartitionPauseOutcome::NotFound);
    assert_eq!(
        repo.set_draining(&d).await?,
        PartitionDrainOutcome::NotFound
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn mode_backoff_drop_and_competing_pause_drain_revalidate_desired_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (change, race) in [
        (Change::Pause(true), "drop"),
        (Change::Pause(true), "same"),
        (Change::Drain(true), "same"),
        (Change::Pause(true), "draining"),
        (Change::Pause(false), "draining"),
        (Change::Drain(false), "paused"),
        (Change::Drain(true), "paused"),
    ] {
        let f = fixture().await?;
        if matches!(change, Change::Pause(false)) {
            mode(&f, "paused").await?;
        } else if matches!(change, Change::Drain(false)) {
            mode(&f, "draining").await?;
        }
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let original = snapshot(&f).await?;
        let mut future = Box::pin(run(
            &f,
            change,
            Some(policy(samples.clone(), 2, Duration::from_millis(500))),
        ));
        tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
        assert_eq!(snapshot(&f).await?, original);
        let expected = match race {
            "drop" => {
                drop(future);
                tokio::time::sleep(Duration::from_millis(550)).await;
                assert_eq!(snapshot(&f).await?, original);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            "same" => {
                run(&f, change, None).await?;
                Observed::Already
            }
            "draining" => {
                assert_eq!(run(&f, Change::Drain(true), None).await?, Observed::Changed);
                Observed::Draining
            }
            "paused" => {
                if matches!(change, Change::Drain(false)) {
                    assert_eq!(
                        run(&f, Change::Drain(false), None).await?,
                        Observed::Changed
                    );
                }
                assert_eq!(run(&f, Change::Pause(true), None).await?, Observed::Changed);
                if matches!(change, Change::Drain(true)) {
                    Observed::Changed
                } else {
                    Observed::Paused
                }
            }
            _ => unreachable!(),
        };
        let committed = snapshot(&f).await?;
        let before = preserved(&f, true).await?;
        assert_eq!(future.await?, expected);
        assert_eq!(preserved(&f, true).await?, before);
        if expected == Observed::Changed {
            let audit:(String,String)=sqlx::query_as("SELECT previous_drain_mode,corrected_drain_mode FROM scheduler_audit WHERE action='partition-drain-changed'").fetch_one(&f.pool).await?;
            assert_eq!(audit, ("paused".into(), "draining".into()));
        } else {
            assert_eq!(snapshot(&f).await?, committed);
        }
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
