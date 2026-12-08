mod support {
    pub mod control_retry;
    pub mod postgres;
    pub mod provider_retry;
    pub mod transaction_retry;
}
use std::{
    num::NonZeroU32,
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
#[derive(Clone, Copy, Debug)]
enum Kind {
    Concurrency,
    Unstarted,
}
impl Kind {
    fn fields(self) -> &'static [&'static str] {
        match self {
            Self::Concurrency => &["max_in_flight", "provider_concurrency_version"],
            Self::Unstarted => &["max_unstarted", "unstarted_capacity_version"],
        }
    }
    fn version(self) -> &'static str {
        match self {
            Self::Concurrency => "provider_concurrency_version",
            Self::Unstarted => "unstarted_capacity_version",
        }
    }
    fn audit_columns(self) -> &'static str {
        match self {
            Self::Concurrency => {
                "previous_max_in_flight,corrected_max_in_flight,previous_concurrency_version,corrected_concurrency_version"
            }
            Self::Unstarted => {
                "previous_unstarted_capacity,corrected_unstarted_capacity,previous_unstarted_capacity_version,corrected_unstarted_capacity_version"
            }
        }
    }
}
const KINDS: [Kind; 2] = [Kind::Concurrency, Kind::Unstarted];
#[derive(Debug, PartialEq)]
enum Observed {
    Changed(u32, u64, u32, u32),
    Already(u64),
    BelowCap(u32),
    AboveConcurrency(u32),
    Busy(u32),
}
fn concurrency(value: u32) -> ProviderConcurrencyCommand {
    ProviderConcurrencyCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        max_in_flight: NonZeroU32::new(value).unwrap(),
    }
}
fn unstarted(value: u32) -> UnstartedCapacityCommand {
    UnstartedCapacityCommand {
        partition: key(),
        actor: actor(),
        reason: reason(),
        max_unstarted: NonZeroU32::new(value).unwrap(),
    }
}
async fn run(
    f: &PostgresFixture,
    kind: Kind,
    value: u32,
    retry: Option<TransactionRetryPolicy>,
) -> Result<Observed, String> {
    match kind {
        Kind::Concurrency => {
            let repo = match retry {
                Some(p) => {
                    PostgresProviderConcurrencyRepository::with_transaction_retry(f.pool.clone(), p)
                }
                None => PostgresProviderConcurrencyRepository::new(f.pool.clone()),
            };
            repo.set_concurrency(&concurrency(value))
                .await
                .map(|r| match r {
                    ProviderConcurrencyOutcome::Changed(s) => Observed::Changed(
                        s.max_in_flight.get(),
                        s.version,
                        s.in_flight,
                        s.unstarted,
                    ),
                    ProviderConcurrencyOutcome::AlreadyInRequestedState(s) => {
                        Observed::Already(s.version)
                    }
                    ProviderConcurrencyOutcome::BelowUnstartedCap { minimum } => {
                        Observed::BelowCap(minimum.get())
                    }
                    ProviderConcurrencyOutcome::NotFound => panic!("missing fixture partition"),
                })
                .map_err(|e| format!("{e:?}"))
        }
        Kind::Unstarted => {
            let repo = match retry {
                Some(p) => {
                    PostgresUnstartedCapacityRepository::with_transaction_retry(f.pool.clone(), p)
                }
                None => PostgresUnstartedCapacityRepository::new(f.pool.clone()),
            };
            repo.set_unstarted_capacity(&unstarted(value))
                .await
                .map(|r| match r {
                    UnstartedCapacityOutcome::Changed(s) => Observed::Changed(
                        s.max_unstarted.get(),
                        s.version,
                        s.in_flight,
                        s.unstarted,
                    ),
                    UnstartedCapacityOutcome::AlreadyInRequestedState(s) => {
                        Observed::Already(s.version)
                    }
                    UnstartedCapacityOutcome::AboveProviderConcurrency { maximum } => {
                        Observed::AboveConcurrency(maximum.get())
                    }
                    UnstartedCapacityOutcome::BelowCurrentReservations { unstarted } => {
                        Observed::Busy(unstarted)
                    }
                    UnstartedCapacityOutcome::NotFound => panic!("missing fixture partition"),
                })
                .map_err(|e| format!("{e:?}"))
        }
    }
}
async fn add_lease(f: &PostgresFixture, user: &str, unstarted: bool) -> Result<(), sqlx::Error> {
    // Fixture-only committed reservations, not a production claim command.
    let mut tx = f.pool.begin().await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count) VALUES ('sample','tenant','provider',$1,2,1,1,1)").bind(user).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at,lease_owner,lease_token,claimed_at,lease_expires_at,handoff_expires_at,attempt_started_at,previous_attempts) VALUES ($1,'sample','tenant','provider',$1,1,$1,1,'inline',1,''::bytea,'leased',clock_timestamp()+interval '2 hours','worker',$1,clock_timestamp(),clock_timestamp()+interval '1 hour',clock_timestamp()+interval '30 minutes',CASE WHEN $2 THEN NULL ELSE clock_timestamp() END,$3)").bind(user).bind(unstarted).bind(i32::from(!unstarted)).execute(&mut *tx).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count=pending_count+1,in_flight=in_flight+1,unstarted=unstarted+$1").bind(i32::from(unstarted)).execute(&mut *tx).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=pending_count+1")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn capacity_retry_versions_audits_once_and_preserves_reservations_above_decreased_ceiling()
-> Result<(), Box<dyn std::error::Error>> {
    for (kind, value) in [
        (Kind::Concurrency, 5),
        (Kind::Concurrency, 2),
        (Kind::Unstarted, 3),
        (Kind::Unstarted, 1),
    ] {
        let f = fixture().await?;
        if matches!(kind, Kind::Concurrency) && value == 2 {
            add_lease(&f, "other-a", false).await?;
            add_lease(&f, "other-b", false).await?;
        }
        let expected_flight = if matches!(kind, Kind::Concurrency) && value == 2 {
            3
        } else {
            1
        };
        inject(
            &f,
            "audit",
            if matches!(kind, Kind::Concurrency) {
                "40001"
            } else {
                "40P01"
            },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let before = preserved(&f, kind.fields()).await?;
        assert_eq!(
            run(
                &f,
                kind,
                value,
                Some(policy(samples.clone(), 3, Duration::from_millis(1)))
            )
            .await?,
            Observed::Changed(value, 2, expected_flight, 1)
        );
        assert_eq!(preserved(&f, kind.fields()).await?, before);
        let audit: (i64, i64, i64, i64, String, String) = sqlx::query_as(&format!(
            "SELECT {},actor,reason FROM scheduler_audit",
            kind.audit_columns()
        ))
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(
            audit,
            (
                if matches!(kind, Kind::Concurrency) {
                    3
                } else {
                    2
                },
                i64::from(value),
                1,
                2,
                "operator".into(),
                "maintenance".into()
            )
        );
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        match kind {
            Kind::Concurrency => {
                let s = PostgresProviderConcurrencyRepository::new(f.pool.clone())
                    .provider_concurrency(&key())
                    .await?
                    .unwrap();
                assert_eq!(
                    (s.max_in_flight.get(), s.version, s.in_flight),
                    (value, 2, expected_flight)
                );
            }
            Kind::Unstarted => {
                let s = PostgresUnstartedCapacityRepository::new(f.pool.clone())
                    .unstarted_capacity(&key())
                    .await?
                    .unwrap();
                assert_eq!(
                    (s.max_unstarted.get(), s.version, s.unstarted),
                    (value, 2, 1)
                );
            }
        }
        let committed = snapshot(&f).await?;
        assert_eq!(
            run(
                &f,
                kind,
                value,
                Some(policy(samples.clone(), 3, Duration::from_millis(1)))
            )
            .await?,
            Observed::Already(2)
        );
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn capacity_retry_exhaustion_nonretryable_and_legacy_leave_policy_and_work_unchanged()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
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
                run(
                    &f,
                    kind,
                    if matches!(kind, Kind::Concurrency) {
                        4
                    } else {
                        1
                    },
                    retry
                )
                .await,
                Err("Unavailable".into())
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
async fn capacity_domain_refusals_missing_and_overflow_never_sample_or_mutate()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        let f = fixture().await?;
        let samples = Arc::new(Samples::default());
        let retry = policy(samples.clone(), 3, Duration::from_millis(1));
        let before = snapshot(&f).await?;
        assert_eq!(
            run(&f, kind, u32::MAX, Some(retry.clone())).await,
            Err("InvalidLimit".into())
        );
        match kind {
            Kind::Concurrency => {
                assert_eq!(
                    run(&f, kind, 1, Some(retry.clone())).await?,
                    Observed::BelowCap(2)
                );
                let mut cmd = concurrency(4);
                cmd.partition.provider = ProviderId::new("absent")?;
                assert_eq!(
                    PostgresProviderConcurrencyRepository::with_transaction_retry(
                        f.pool.clone(),
                        retry.clone()
                    )
                    .set_concurrency(&cmd)
                    .await?,
                    ProviderConcurrencyOutcome::NotFound
                );
            }
            Kind::Unstarted => {
                assert_eq!(
                    run(&f, kind, 4, Some(retry.clone())).await?,
                    Observed::AboveConcurrency(3)
                );
                let mut cmd = unstarted(1);
                cmd.partition.provider = ProviderId::new("absent")?;
                assert_eq!(
                    PostgresUnstartedCapacityRepository::with_transaction_retry(
                        f.pool.clone(),
                        retry.clone()
                    )
                    .set_unstarted_capacity(&cmd)
                    .await?,
                    UnstartedCapacityOutcome::NotFound
                );
            }
        }
        assert_eq!(snapshot(&f).await?, before);
        sqlx::query(&format!(
            "UPDATE scheduler_partitions SET {}=9223372036854775807",
            kind.version()
        ))
        .execute(&f.pool)
        .await?;
        let before = snapshot(&f).await?;
        assert_eq!(
            run(
                &f,
                kind,
                if matches!(kind, Kind::Concurrency) {
                    4
                } else {
                    1
                },
                Some(retry)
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
async fn capacity_backoff_rechecks_setters_current_limits_usage_and_exhausted_versions()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for race in if matches!(kind, Kind::Concurrency) {
            vec!["drop", "same", "different", "cap", "exhausted"]
        } else {
            vec![
                "drop",
                "same",
                "different",
                "concurrency",
                "busy",
                "exhausted",
            ]
        } {
            let f = fixture().await?;
            inject(&f, "audit", "40001", 1).await?;
            let samples = Arc::new(Samples::default());
            let value = match (kind, race) {
                (Kind::Concurrency, "different") => 4,
                (Kind::Concurrency, _) => 2,
                (Kind::Unstarted, "concurrency") => 3,
                _ => 1,
            };
            let before = snapshot(&f).await?;
            let mut future = Box::pin(run(
                &f,
                kind,
                value,
                Some(policy(samples.clone(), 2, Duration::from_millis(500))),
            ));
            tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
            assert_eq!(snapshot(&f).await?, before);
            let expected = match race {
                "drop" => {
                    drop(future);
                    tokio::time::sleep(Duration::from_millis(550)).await;
                    assert_eq!(snapshot(&f).await?, before);
                    assert_eq!(calls(&f).await?, 1);
                    continue;
                }
                "same" => {
                    run(&f, kind, value, None).await?;
                    Ok(Observed::Already(2))
                }
                "different" => {
                    run(
                        &f,
                        kind,
                        if matches!(kind, Kind::Concurrency) {
                            5
                        } else {
                            3
                        },
                        None,
                    )
                    .await?;
                    Ok(Observed::Changed(value, 3, 1, 1))
                }
                "cap" => {
                    run(&f, Kind::Unstarted, 3, None).await?;
                    Ok(Observed::BelowCap(3))
                }
                "concurrency" => {
                    run(&f, Kind::Concurrency, 2, None).await?;
                    Ok(Observed::AboveConcurrency(2))
                }
                "busy" => {
                    add_lease(&f, "new-unstarted", true).await?;
                    Ok(Observed::Busy(2))
                }
                "exhausted" => {
                    sqlx::query(&format!(
                        "UPDATE scheduler_partitions SET {}=9223372036854775807",
                        kind.version()
                    ))
                    .execute(&f.pool)
                    .await?;
                    Err("VersionExhausted".into())
                }
                _ => unreachable!(),
            };
            let committed = snapshot(&f).await?;
            let protected = preserved(&f, kind.fields()).await?;
            assert_eq!(future.await, expected);
            assert_eq!(preserved(&f, kind.fields()).await?, protected);
            if race == "different" {
                let audits: Vec<(i64, i64, i64, i64)> = sqlx::query_as(&format!(
                    "SELECT {} FROM scheduler_audit ORDER BY audit_id",
                    kind.audit_columns()
                ))
                .fetch_all(&f.pool)
                .await?;
                assert_eq!(
                    audits,
                    if matches!(kind, Kind::Concurrency) {
                        vec![(3, 5, 1, 2), (5, 4, 2, 3)]
                    } else {
                        vec![(2, 3, 1, 2), (3, 1, 2, 3)]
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
