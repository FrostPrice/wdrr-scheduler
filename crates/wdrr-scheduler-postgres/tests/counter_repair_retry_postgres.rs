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
type AuditRow = (
    String,
    String,
    String,
    Option<String>,
    i64,
    i64,
    Option<i64>,
    Option<i64>,
);
#[derive(Clone, Copy, Debug)]
enum Kind {
    Partition,
    Global,
}
const KINDS: [Kind; 2] = [Kind::Partition, Kind::Global];
#[derive(Debug, PartialEq)]
enum Observed {
    Partition(PartitionCounterValues, PartitionCounterValues),
    Global(u64, u64),
    Already,
    Incomplete,
    Exceeds,
}
fn partition(limit: u16) -> PartitionCounterRepairCommand {
    PartitionCounterRepairCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}
fn global(limit: u16) -> GlobalCapacityRepairCommand {
    GlobalCapacityRepairCommand {
        actor: actor(),
        reason: reason(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}
fn values(pending: u64, in_flight: u32, unstarted: u32) -> PartitionCounterValues {
    PartitionCounterValues {
        pending,
        in_flight,
        unstarted,
    }
}
async fn setup(kind: Kind) -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let sql = match kind {
        Kind::Partition => {
            "UPDATE scheduler_partitions SET pending_count=3,in_flight=2,unstarted=2"
        }
        Kind::Global => "UPDATE scheduler_capacity SET pending_count=3",
    };
    sqlx::query(sql).execute(&f.pool).await?;
    Ok(f)
}
async fn run(
    f: &PostgresFixture,
    kind: Kind,
    limit: u16,
    retry: Option<TransactionRetryPolicy>,
) -> Result<Observed, CounterRepairError> {
    let r = match retry {
        Some(p) => PostgresCounterRepairRepository::with_transaction_retry(f.pool.clone(), p),
        None => PostgresCounterRepairRepository::new(f.pool.clone()),
    };
    match kind {
        Kind::Partition => r
            .repair_partition_counters(&partition(limit))
            .await
            .map(|r| match r {
                CounterRepairOutcome::Repaired {
                    previous,
                    corrected,
                } => Observed::Partition(previous, corrected),
                CounterRepairOutcome::AlreadyCorrect => Observed::Already,
                CounterRepairOutcome::Incomplete => Observed::Incomplete,
                CounterRepairOutcome::ExceedsLimits => Observed::Exceeds,
                CounterRepairOutcome::NotFound => panic!("missing fixture partition"),
            }),
        Kind::Global => r
            .repair_global_capacity(&global(limit))
            .await
            .map(|r| match r {
                CounterRepairOutcome::Repaired {
                    previous,
                    corrected,
                } => Observed::Global(previous, corrected),
                CounterRepairOutcome::AlreadyCorrect => Observed::Already,
                CounterRepairOutcome::Incomplete => Observed::Incomplete,
                CounterRepairOutcome::ExceedsLimits => Observed::Exceeds,
                CounterRepairOutcome::NotFound => panic!("missing fixture capacity"),
            }),
    }
}
async fn preserved(f: &PostgresFixture, kind: Kind) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p)-CASE WHEN $1 THEN ARRAY['pending_count','in_flight','unstarted'] ELSE ARRAY[]::text[] END ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(to_jsonb(c)-CASE WHEN $1 THEN ARRAY[]::text[] ELSE ARRAY['pending_count','updated_at'] END) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").bind(matches!(kind,Kind::Partition)).fetch_one(&f.pool).await
}
async fn lower_policy(f: &PostgresFixture, kind: Kind) -> Result<(), sqlx::Error> {
    // Fixture-only policy/counter corruption. No application quota setter is
    // implied; repair must refuse an exact recount above current durable policy.
    let sql = match kind {
        Kind::Partition => "UPDATE scheduler_partitions SET pending_count=1,max_pending=1",
        Kind::Global => "UPDATE scheduler_capacity SET pending_count=1,max_pending=1",
    };
    sqlx::query(sql).execute(&f.pool).await?;
    Ok(())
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
async fn counter_repair_retry_commits_one_exact_scoped_correction_and_preserves_other_state()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        let f = setup(kind).await?;
        inject(
            &f,
            "audit",
            if matches!(kind, Kind::Partition) {
                "40001"
            } else {
                "40P01"
            },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let before = preserved(&f, kind).await?;
        assert_eq!(
            run(
                &f,
                kind,
                2,
                Some(policy(samples.clone(), 3, Duration::from_millis(1)))
            )
            .await?,
            match kind {
                Kind::Partition => Observed::Partition(values(3, 2, 2), values(2, 1, 1)),
                Kind::Global => Observed::Global(3, 2),
            }
        );
        assert_eq!(preserved(&f, kind).await?, before);
        let audit:AuditRow=sqlx::query_as("SELECT actor,reason,scope,namespace,previous_pending_count,corrected_pending_count,previous_in_flight,corrected_in_flight FROM scheduler_audit").fetch_one(&f.pool).await?;
        assert_eq!(
            audit,
            match kind {
                Kind::Partition => (
                    "operator".into(),
                    "maintenance".into(),
                    "partition".into(),
                    Some("sample".into()),
                    3,
                    2,
                    Some(2),
                    Some(1)
                ),
                Kind::Global => (
                    "operator".into(),
                    "maintenance".into(),
                    "global".into(),
                    None,
                    3,
                    2,
                    None,
                    None
                ),
            }
        );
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
async fn counter_repair_exhaustion_nonretryable_and_legacy_preserve_exact_before_state()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for (state, configured, count, sampled) in [
            ("40001", true, 2, 1),
            ("23505", true, 1, 0),
            ("40P01", false, 1, 0),
        ] {
            let f = setup(kind).await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let retry = if configured {
                Some(policy(samples.clone(), 2, Duration::from_millis(1)))
            } else {
                None
            };
            let before = snapshot(&f).await?;
            assert_eq!(
                run(&f, kind, 2, retry).await,
                Err(CounterRepairError::Unavailable)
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
async fn counter_repair_incomplete_above_policy_and_missing_scopes_do_not_retry_or_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        let f = setup(kind).await?;
        let samples = Arc::new(Samples::default());
        let retry = policy(samples.clone(), 3, Duration::from_millis(1));
        let before = snapshot(&f).await?;
        assert_eq!(
            run(&f, kind, 1, Some(retry.clone())).await?,
            Observed::Incomplete
        );
        assert_eq!(snapshot(&f).await?, before);
        lower_policy(&f, kind).await?;
        let before = snapshot(&f).await?;
        assert_eq!(
            run(&f, kind, 2, Some(retry.clone())).await?,
            Observed::Exceeds
        );
        assert_eq!(snapshot(&f).await?, before);
        let mut missing = partition(2);
        missing.partition.provider = ProviderId::new("absent")?;
        assert_eq!(
            PostgresCounterRepairRepository::with_transaction_retry(f.pool.clone(), retry)
                .repair_partition_counters(&missing)
                .await?,
            CounterRepairOutcome::NotFound
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    }
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let samples = Arc::new(Samples::default());
    assert_eq!(
        PostgresCounterRepairRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(1))
        )
        .repair_global_capacity(&global(2))
        .await?,
        CounterRepairOutcome::NotFound
    );
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn counter_repair_backoff_recounts_membership_and_current_limits_with_original_budget()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for race in ["drop", "same", "different", "budget", "limits"] {
            let f = setup(kind).await?;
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
                "limits" => {
                    lower_policy(&f, kind).await?;
                    Observed::Exceeds
                }
                "different" => {
                    let sql = match kind {
                        Kind::Partition => {
                            "UPDATE scheduler_partitions SET pending_count=4,in_flight=3,unstarted=2"
                        }
                        Kind::Global => "UPDATE scheduler_capacity SET pending_count=4",
                    };
                    sqlx::query(sql).execute(&f.pool).await?;
                    match kind {
                        Kind::Partition => Observed::Partition(values(4, 3, 2), values(2, 1, 1)),
                        Kind::Global => Observed::Global(4, 2),
                    }
                }
                _ => unreachable!(),
            };
            let committed = snapshot(&f).await?;
            let protected = preserved(&f, kind).await?;
            assert_eq!(future.await?, expected);
            assert_eq!(preserved(&f, kind).await?, protected);
            if race == "different" {
                let audit: (i64, i64) = sqlx::query_as(
                    "SELECT previous_pending_count,corrected_pending_count FROM scheduler_audit",
                )
                .fetch_one(&f.pool)
                .await?;
                assert_eq!(audit, (4, 2));
            } else {
                assert_eq!(snapshot(&f).await?, committed);
            }
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}
