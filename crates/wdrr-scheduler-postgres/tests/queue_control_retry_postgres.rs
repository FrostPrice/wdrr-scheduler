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
    Hold(bool),
    Weight(u32),
}
#[derive(Debug, PartialEq)]
enum Observed {
    Changed,
    Weight(u32, u32),
    Already,
    Maximum(u32),
}
fn hold_command() -> QueueHoldCommand {
    QueueHoldCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: actor(),
        reason: reason(),
    }
}
fn weight_command(value: u32) -> QueueWeightCommand {
    QueueWeightCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: actor(),
        reason: reason(),
        weight: Weight::new(value).unwrap(),
    }
}
async fn run(
    f: &PostgresFixture,
    change: Change,
    retry: Option<TransactionRetryPolicy>,
) -> Result<Observed, String> {
    match change {
        Change::Hold(held) => {
            let repo = match retry {
                Some(p) => PostgresQueueHoldRepository::with_transaction_retry(f.pool.clone(), p),
                None => PostgresQueueHoldRepository::new(f.pool.clone()),
            };
            repo.set_held(&hold_command(), held)
                .await
                .map(|r| match r {
                    QueueHoldOutcome::Changed => Observed::Changed,
                    QueueHoldOutcome::AlreadyInRequestedState => Observed::Already,
                    QueueHoldOutcome::NotFound => panic!("missing fixture queue"),
                })
                .map_err(|e| format!("{e:?}"))
        }
        Change::Weight(value) => {
            let repo = match retry {
                Some(p) => PostgresQueueWeightRepository::with_transaction_retry(f.pool.clone(), p),
                None => PostgresQueueWeightRepository::new(f.pool.clone()),
            };
            repo.set_weight(&weight_command(value))
                .await
                .map(|r| match r {
                    QueueWeightOutcome::Changed { previous, current } => {
                        Observed::Weight(previous.get(), current.get())
                    }
                    QueueWeightOutcome::AlreadyInRequestedState => Observed::Already,
                    QueueWeightOutcome::ExceedsMaximum { maximum } => {
                        Observed::Maximum(maximum.get())
                    }
                    QueueWeightOutcome::NotFound => panic!("missing fixture queue"),
                })
                .map_err(|e| format!("{e:?}"))
        }
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_controls_retry_one_audited_change_without_resetting_credit_or_leases()
-> Result<(), Box<dyn std::error::Error>> {
    for change in [
        Change::Hold(true),
        Change::Hold(false),
        Change::Weight(2),
        Change::Weight(1),
    ] {
        let f = fixture().await?;
        if matches!(change, Change::Hold(false)) {
            sqlx::query("UPDATE scheduler_user_queues SET held=true")
                .execute(&f.pool)
                .await?;
        }
        if matches!(change, Change::Weight(1)) {
            sqlx::query("UPDATE scheduler_user_queues SET weight=3")
                .execute(&f.pool)
                .await?;
        }
        inject(
            &f,
            "audit",
            if matches!(change, Change::Hold(_)) {
                "40001"
            } else {
                "40P01"
            },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let before = preserved(&f, false).await?;
        let observed = run(
            &f,
            change,
            Some(policy(samples.clone(), 3, Duration::from_millis(1))),
        )
        .await?;
        let expected = match change {
            Change::Hold(_) => Observed::Changed,
            Change::Weight(v) => Observed::Weight(if v == 1 { 3 } else { 1 }, v),
        };
        assert_eq!(observed, expected);
        assert_eq!(preserved(&f, false).await?, before);
        let state: (bool, i32) = sqlx::query_as("SELECT held,weight FROM scheduler_user_queues")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(
            state,
            match change {
                Change::Hold(held) => (held, 1),
                Change::Weight(v) => (false, v as i32),
            }
        );
        let audit: (String, String, Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT actor,reason,previous_queue_weight,corrected_queue_weight FROM scheduler_audit",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!((&*audit.0, &*audit.1), ("operator", "maintenance"));
        match change {
            Change::Weight(v) => assert_eq!(
                (audit.2, audit.3),
                (Some(if v == 1 { 3 } else { 1 }), Some(i64::from(v)))
            ),
            Change::Hold(_) => assert_eq!((audit.2, audit.3), (None, None)),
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
async fn queue_control_exhaustion_nonretryable_and_legacy_leave_no_partial_audit_or_change()
-> Result<(), Box<dyn std::error::Error>> {
    for change in [Change::Hold(true), Change::Weight(2)] {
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
            assert_eq!(run(&f, change, retry).await, Err("Unavailable".into()));
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_control_missing_and_over_maximum_are_nonretryable_observations()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let samples = Arc::new(Samples::default());
    let retry = policy(samples.clone(), 3, Duration::from_millis(1));
    let before = snapshot(&f).await?;
    assert_eq!(
        run(&f, Change::Weight(5), Some(retry.clone())).await?,
        Observed::Maximum(4)
    );
    let hold = PostgresQueueHoldRepository::with_transaction_retry(f.pool.clone(), retry.clone());
    let weight = PostgresQueueWeightRepository::with_transaction_retry(f.pool.clone(), retry);
    let mut hc = hold_command();
    hc.effective_user = EffectiveUserId::new("absent")?;
    let mut wc = weight_command(2);
    wc.effective_user = EffectiveUserId::new("absent")?;
    assert_eq!(hold.set_held(&hc, true).await?, QueueHoldOutcome::NotFound);
    assert_eq!(weight.set_weight(&wc).await?, QueueWeightOutcome::NotFound);
    hc.partition.provider = ProviderId::new("absent")?;
    wc.partition.provider = ProviderId::new("absent")?;
    assert_eq!(hold.set_held(&hc, true).await?, QueueHoldOutcome::NotFound);
    assert_eq!(weight.set_weight(&wc).await?, QueueWeightOutcome::NotFound);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    assert_eq!(snapshot(&f).await?, before);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_control_backoff_drop_competing_values_and_new_maximum_revalidate_locked_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (change, race) in [
        (Change::Hold(true), "drop"),
        (Change::Hold(true), "same"),
        (Change::Hold(false), "same"),
        (Change::Weight(2), "same"),
        (Change::Weight(2), "different"),
        (Change::Weight(3), "maximum"),
    ] {
        let f = fixture().await?;
        if matches!(change, Change::Hold(false)) {
            sqlx::query("UPDATE scheduler_user_queues SET held=true")
                .execute(&f.pool)
                .await?;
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
            "different" => {
                assert_eq!(
                    run(&f, Change::Weight(4), None).await?,
                    Observed::Weight(1, 4)
                );
                Observed::Weight(4, 2)
            }
            "maximum" => {
                sqlx::query("UPDATE scheduler_partitions SET max_weight=2")
                    .execute(&f.pool)
                    .await?;
                Observed::Maximum(2)
            }
            _ => unreachable!(),
        };
        let committed = snapshot(&f).await?;
        let preserved_before = preserved(&f, false).await?;
        assert_eq!(future.await?, expected);
        assert_eq!(preserved(&f, false).await?, preserved_before);
        if race == "different" {
            let audits:Vec<(i64,i64)>=sqlx::query_as("SELECT previous_queue_weight,corrected_queue_weight FROM scheduler_audit ORDER BY audit_id").fetch_all(&f.pool).await?;
            assert_eq!(audits, vec![(1, 4), (4, 2)]);
        } else {
            assert_eq!(snapshot(&f).await?, committed);
        }
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
