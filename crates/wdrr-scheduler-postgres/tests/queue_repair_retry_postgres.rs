mod support {
    pub mod control_retry;
    pub mod postgres;
    pub mod transaction_retry;
}
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};
use support::{
    control_retry::{actor, fixture, key, reason},
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
#[derive(Clone, Copy, Debug)]
enum Kind {
    Head,
    Queue,
}
const KINDS: [Kind; 2] = [Kind::Head, Kind::Queue];
#[derive(Debug, PartialEq)]
enum Observed {
    Head(u64, u64),
    Queue(QueueRepairValues, QueueRepairValues),
    Already,
    Incomplete,
    Exceeds,
    Mismatch(u64, u64),
}
fn head_command(limit: u16) -> HeadRepairCommand {
    HeadRepairCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: actor(),
        reason: reason(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}
fn queue_command(limit: u16) -> QueueRepairCommand {
    QueueRepairCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: actor(),
        reason: reason(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}
fn values(pending: u64, head: u64) -> QueueRepairValues {
    QueueRepairValues {
        pending,
        head: Some(head),
    }
}
async fn setup(
    kind: Kind,
    counter_only: bool,
) -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = fixture().await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=$1,head_sequence=$2")
        .bind(if matches!(kind, Kind::Head) { 2_i64 } else { 3 })
        .bind(if counter_only { 1_i64 } else { 2 })
        .execute(&f.pool)
        .await?;
    Ok(f)
}
async fn run(
    f: &PostgresFixture,
    kind: Kind,
    limit: u16,
    retry: Option<TransactionRetryPolicy>,
) -> Result<Observed, String> {
    match kind {
        Kind::Head => {
            let r = match retry {
                Some(p) => PostgresHeadRepairRepository::with_transaction_retry(f.pool.clone(), p),
                None => PostgresHeadRepairRepository::new(f.pool.clone()),
            };
            r.repair_head(&head_command(limit))
                .await
                .map(|r| match r {
                    HeadRepairOutcome::Repaired {
                        previous,
                        corrected,
                    } => Observed::Head(previous, corrected),
                    HeadRepairOutcome::AlreadyCorrect => Observed::Already,
                    HeadRepairOutcome::Incomplete => Observed::Incomplete,
                    HeadRepairOutcome::CountMismatch { stored, observed } => {
                        Observed::Mismatch(stored, observed)
                    }
                    HeadRepairOutcome::NotFound => panic!("missing fixture queue"),
                })
                .map_err(|e| format!("{e:?}"))
        }
        Kind::Queue => {
            let r = match retry {
                Some(p) => PostgresQueueRepairRepository::with_transaction_retry(f.pool.clone(), p),
                None => PostgresQueueRepairRepository::new(f.pool.clone()),
            };
            r.repair_queue(&queue_command(limit))
                .await
                .map(|r| match r {
                    QueueRepairOutcome::Repaired {
                        previous,
                        corrected,
                    } => Observed::Queue(previous, corrected),
                    QueueRepairOutcome::AlreadyCorrect => Observed::Already,
                    QueueRepairOutcome::Incomplete => Observed::Incomplete,
                    QueueRepairOutcome::ExceedsLimits => Observed::Exceeds,
                    QueueRepairOutcome::NotFound => panic!("missing fixture queue"),
                })
                .map_err(|e| format!("{e:?}"))
        }
    }
}
async fn preserved(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q)-ARRAY['head_sequence','pending_count','deficit','visit_funded'] ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await
}
async fn admit(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let job = NewJob {
        id: JobId::new("job-c")?,
        partition: key(),
        effective_user: EffectiveUserId::new("user")?,
        original_user: None,
        application_reference: ApplicationReferenceId::new("request-c")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: std::num::NonZeroU16::new(1).unwrap(),
            bytes: vec![1],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&job)
            .await?,
        AdmissionOutcome::Accepted
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_repairs_retry_one_correction_audit_and_preserve_credit_rules_and_live_work()
-> Result<(), Box<dyn std::error::Error>> {
    for (kind, counter_only) in [
        (Kind::Head, false),
        (Kind::Queue, false),
        (Kind::Queue, true),
    ] {
        let f = setup(kind, counter_only).await?;
        inject(
            &f,
            "audit",
            if matches!(kind, Kind::Head) {
                "40001"
            } else {
                "40P01"
            },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let before = preserved(&f).await?;
        let result = run(
            &f,
            kind,
            2,
            Some(policy(samples.clone(), 3, Duration::from_millis(1))),
        )
        .await?;
        assert_eq!(
            result,
            match kind {
                Kind::Head => Observed::Head(2, 1),
                Kind::Queue =>
                    Observed::Queue(values(3, if counter_only { 1 } else { 2 }), values(2, 1)),
            }
        );
        assert_eq!(preserved(&f).await?, before);
        let queue: (i64, i64, i64, bool) = sqlx::query_as(
            "SELECT pending_count,head_sequence,deficit,visit_funded FROM scheduler_user_queues",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(
            queue,
            if counter_only {
                (2, 1, 3, true)
            } else {
                (2, 1, 0, false)
            }
        );
        let identity: (String, String) = sqlx::query_as("SELECT actor,reason FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(identity, ("operator".into(), "maintenance".into()));
        match kind {
            Kind::Head => {
                let a: (i64, i64) = sqlx::query_as(
                    "SELECT previous_head_sequence,corrected_head_sequence FROM scheduler_audit",
                )
                .fetch_one(&f.pool)
                .await?;
                assert_eq!(a, (2, 1));
            }
            Kind::Queue => {
                let a:(i64,i64,i64,i64)=sqlx::query_as("SELECT previous_queue_head,corrected_queue_head,previous_queue_pending,corrected_queue_pending FROM scheduler_audit").fetch_one(&f.pool).await?;
                assert_eq!(a, (if counter_only { 1 } else { 2 }, 1, 3, 2));
            }
        }
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let committed = snapshot(&f).await?;
        assert_eq!(
            run(
                &f,
                kind,
                2,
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
async fn queue_repair_exhaustion_nonretryable_and_legacy_leave_corrupt_before_state_untouched()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for (state, configured, count, sampled) in [
            ("40001", true, 2, 1),
            ("23505", true, 1, 0),
            ("40P01", false, 1, 0),
        ] {
            let f = setup(kind, false).await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let retry = if configured {
                Some(policy(samples.clone(), 2, Duration::from_millis(1)))
            } else {
                None
            };
            let before = snapshot(&f).await?;
            assert_eq!(run(&f, kind, 2, retry).await, Err("Unavailable".into()));
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
        }
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_repair_budget_policy_count_missing_and_allocator_refusals_do_not_retry_or_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        let f = setup(kind, false).await?;
        let samples = Arc::new(Samples::default());
        let retry = policy(samples.clone(), 3, Duration::from_millis(1));
        let before = snapshot(&f).await?;
        assert_eq!(
            run(&f, kind, 1, Some(retry.clone())).await?,
            Observed::Incomplete
        );
        assert_eq!(snapshot(&f).await?, before);
        match kind {
            Kind::Head => {
                let r = PostgresHeadRepairRepository::with_transaction_retry(
                    f.pool.clone(),
                    retry.clone(),
                );
                let mut c = head_command(2);
                c.effective_user = EffectiveUserId::new("absent")?;
                assert_eq!(r.repair_head(&c).await?, HeadRepairOutcome::NotFound);
                sqlx::query("UPDATE scheduler_user_queues SET pending_count=3")
                    .execute(&f.pool)
                    .await?;
                let before = snapshot(&f).await?;
                assert_eq!(
                    run(&f, kind, 2, Some(retry.clone())).await?,
                    Observed::Mismatch(3, 2)
                );
                assert_eq!(snapshot(&f).await?, before);
            }
            Kind::Queue => {
                let r = PostgresQueueRepairRepository::with_transaction_retry(
                    f.pool.clone(),
                    retry.clone(),
                );
                let mut c = queue_command(2);
                c.effective_user = EffectiveUserId::new("absent")?;
                assert_eq!(r.repair_queue(&c).await?, QueueRepairOutcome::NotFound);
                sqlx::query("UPDATE scheduler_partitions SET max_user_pending=1")
                    .execute(&f.pool)
                    .await?;
                let before = snapshot(&f).await?;
                assert_eq!(
                    run(&f, kind, 2, Some(retry.clone())).await?,
                    Observed::Exceeds
                );
                assert_eq!(snapshot(&f).await?, before);
            }
        }
        // Invalid allocator fixture: no repair may invent allocator state.
        sqlx::raw_sql("UPDATE scheduler_partitions SET max_user_pending=10; UPDATE scheduler_user_queues SET pending_count=2,head_sequence=1,next_sequence=2; UPDATE scheduler_jobs SET user_sequence=3 WHERE job_id='job-a'").execute(&f.pool).await?;
        let before = snapshot(&f).await?;
        assert_eq!(
            run(&f, kind, 2, Some(retry)).await,
            Err("InconsistentState".into())
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn queue_repair_backoff_recounts_current_membership_budget_and_actual_drift()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for race in ["drop", "same", "different", "budget", "refusal"] {
            let f = setup(kind, false).await?;
            inject(&f, "audit", "40001", 1).await?;
            let samples = Arc::new(Samples::default());
            let before = snapshot(&f).await?;
            let mut future = Box::pin(run(
                &f,
                kind,
                2,
                Some(policy(samples.clone(), 2, Duration::from_millis(700))),
            ));
            tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
            assert_eq!(snapshot(&f).await?, before);
            let expected = match race {
                "drop" => {
                    drop(future);
                    tokio::time::sleep(Duration::from_millis(750)).await;
                    assert_eq!(snapshot(&f).await?, before);
                    assert_eq!(calls(&f).await?, 1);
                    continue;
                }
                "same" => {
                    run(&f, kind, 2, None).await?;
                    Observed::Already
                }
                "budget" => {
                    run(&f, kind, 2, None).await?;
                    admit(&f).await?;
                    Observed::Incomplete
                }
                // Fixture corruption, not supported head/count mutation APIs.
                "different" => match kind {
                    Kind::Head => {
                        sqlx::query(
                            "UPDATE scheduler_user_queues SET next_sequence=4,head_sequence=3",
                        )
                        .execute(&f.pool)
                        .await?;
                        Observed::Head(3, 1)
                    }
                    Kind::Queue => {
                        sqlx::query("UPDATE scheduler_user_queues SET pending_count=4")
                            .execute(&f.pool)
                            .await?;
                        Observed::Queue(values(4, 2), values(2, 1))
                    }
                },
                "refusal" => match kind {
                    Kind::Head => {
                        sqlx::query("UPDATE scheduler_user_queues SET pending_count=3")
                            .execute(&f.pool)
                            .await?;
                        Observed::Mismatch(3, 2)
                    }
                    Kind::Queue => {
                        sqlx::query("UPDATE scheduler_partitions SET max_user_pending=1")
                            .execute(&f.pool)
                            .await?;
                        Observed::Exceeds
                    }
                },
                _ => unreachable!(),
            };
            let committed = snapshot(&f).await?;
            let protected = preserved(&f).await?;
            assert_eq!(future.await?, expected);
            assert_eq!(preserved(&f).await?, protected);
            if race == "different" {
                let audit:(i64,i64)=match kind {Kind::Head=>sqlx::query_as("SELECT previous_head_sequence,corrected_head_sequence FROM scheduler_audit").fetch_one(&f.pool).await?,Kind::Queue=>sqlx::query_as("SELECT previous_queue_pending,corrected_queue_pending FROM scheduler_audit").fetch_one(&f.pool).await?};
                assert_eq!(
                    audit,
                    if matches!(kind, Kind::Head) {
                        (3, 1)
                    } else {
                        (4, 2)
                    }
                );
            } else {
                assert_eq!(snapshot(&f).await?, committed);
            }
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}
