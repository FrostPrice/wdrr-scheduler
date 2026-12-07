mod support {
    pub mod postgres;
    pub mod transaction_retry;
}
use std::{
    num::NonZeroU16,
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};
use support::{
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy as retry_policy, snapshot},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
#[derive(Clone, Copy, Debug)]
enum Kind {
    Partition,
    Global,
}
const KINDS: [Kind; 2] = [Kind::Partition, Kind::Global];
impl Kind {
    fn action(self) -> &'static str {
        match self {
            Self::Partition => "partition-provisioned",
            Self::Global => "capacity-provisioned",
        }
    }
    fn conflict(self) -> ProvisionError {
        match self {
            Self::Partition => ProvisionError::ConflictingPartition,
            Self::Global => ProvisionError::ConflictingCapacity,
        }
    }
}
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn policy(limit: u64) -> PartitionProvision {
    PartitionProvision::new(
        key(),
        Weight::new(1).unwrap(),
        SchedulerConfig::new(
            WdrConfig::new(2, 4, 4, 8).unwrap(),
            UserRateScope::TenantGlobal,
            16,
        )
        .unwrap(),
        UserRateLimit::new(Duration::from_millis(1)).unwrap(),
        ProviderLimits::new(Duration::from_millis(1), 2).unwrap(),
        limit,
        2,
        1,
    )
    .unwrap()
}
async fn fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    Ok(f)
}
async fn run(
    f: &PostgresFixture,
    kind: Kind,
    limit: u64,
    actor: &str,
    retry: Option<TransactionRetryPolicy>,
) -> Result<ProvisionOutcome, ProvisionError> {
    match kind {
        Kind::Partition => {
            let r = match retry {
                Some(p) => PostgresPartitionProvisioner::with_transaction_retry(f.pool.clone(), p),
                None => PostgresPartitionProvisioner::new(f.pool.clone()),
            };
            r.provision(&policy(limit), actor).await
        }
        Kind::Global => {
            let r = match retry {
                Some(p) => PostgresCapacityProvisioner::with_transaction_retry(f.pool.clone(), p),
                None => PostgresCapacityProvisioner::new(f.pool.clone()),
            };
            r.provision(GlobalCapacityProvision::new(limit)?, actor)
                .await
        }
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provisioning_known_abort_retries_create_one_row_and_correctly_scoped_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for state in ["40001", "40P01"] {
            let f = fixture().await?;
            inject(&f, "audit", state, 1).await?;
            let samples = Arc::new(Samples::default());
            let retry = retry_policy(samples.clone(), 3, Duration::from_millis(1));
            assert_eq!(
                run(&f, kind, 3, "original-actor", Some(retry.clone())).await?,
                ProvisionOutcome::Created
            );
            let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM scheduler_partitions),(SELECT count(*) FROM scheduler_capacity),(SELECT count(*) FROM scheduler_audit)").fetch_one(&f.pool).await?;
            assert_eq!(
                counts,
                if matches!(kind, Kind::Partition) {
                    (1, 0, 1)
                } else {
                    (0, 1, 1)
                }
            );
            let audit: (String, String, String, Option<String>) =
                sqlx::query_as("SELECT actor,action,scope,namespace FROM scheduler_audit")
                    .fetch_one(&f.pool)
                    .await?;
            assert_eq!(
                audit,
                (
                    "original-actor".into(),
                    kind.action().into(),
                    if matches!(kind, Kind::Partition) {
                        "partition".into()
                    } else {
                        "global".into()
                    },
                    if matches!(kind, Kind::Partition) {
                        Some("sample".into())
                    } else {
                        None
                    }
                )
            );
            assert_eq!(calls(&f).await?, 2);
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
            let committed = snapshot(&f).await?;
            assert_eq!(
                run(&f, kind, 3, "repeat-actor", Some(retry.clone())).await?,
                ProvisionOutcome::AlreadyPresent
            );
            assert_eq!(
                run(&f, kind, 4, "repeat-actor", Some(retry)).await,
                Err(kind.conflict())
            );
            assert_eq!(snapshot(&f).await?, committed);
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provisioning_exhaustion_nonretryable_legacy_and_actor_validation_never_leak_rows()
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
                Some(retry_policy(samples.clone(), 2, Duration::from_millis(1)))
            } else {
                None
            };
            let before = snapshot(&f).await?;
            assert_eq!(
                run(&f, kind, 3, "original-actor", retry).await,
                Err(ProvisionError::Unavailable)
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, count);
            assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
            f.pool.close().await;
            let validation = Arc::new(Samples::default());
            let p = retry_policy(validation.clone(), 3, Duration::from_millis(1));
            for actor in [String::new(), "bad\0actor".into(), "x".repeat(256)] {
                assert_eq!(
                    run(&f, kind, 3, &actor, Some(p.clone())).await,
                    Err(ProvisionError::Invalid("audit actor"))
                );
            }
            assert_eq!(
                run(&f, kind, 3, "valid-actor", Some(p)).await,
                Err(ProvisionError::Unavailable)
            );
            assert_eq!(validation.calls.load(Ordering::SeqCst), 0);
        }
    }
    Ok(())
}
async fn live_state(f: &PostgresFixture, kind: Kind) -> Result<(), Box<dyn std::error::Error>> {
    run(
        f,
        match kind {
            Kind::Partition => Kind::Global,
            Kind::Global => Kind::Partition,
        },
        3,
        "bootstrap",
        None,
    )
    .await?;
    for id in ["job-a", "job-b"] {
        let job = NewJob {
            id: JobId::new(id)?,
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(id)?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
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
    }
    PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(
            &key(),
            &CoordinatorId::new("owner")?,
            Duration::from_secs(60),
        )
        .await?;
    PostgresPartitionPauseRepository::new(f.pool.clone())
        .set_paused(&PartitionPauseCommand {
            partition: key(),
            actor: ActorId::new("other-actor")?,
            reason: ErrorCode::new("maintenance")?,
            paused: true,
        })
        .await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provisioning_backoff_drop_matching_and_conflicting_creators_preserve_live_state()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in KINDS {
        for race in ["drop", "same", "different"] {
            let f = fixture().await?;
            inject(&f, "audit", "40001", 1).await?;
            let samples = Arc::new(Samples::default());
            let before = snapshot(&f).await?;
            let mut future = Box::pin(run(
                &f,
                kind,
                3,
                "original-actor",
                Some(retry_policy(samples.clone(), 2, Duration::from_millis(700))),
            ));
            tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
            assert_eq!(snapshot(&f).await?, before);
            if race == "drop" {
                drop(future);
                tokio::time::sleep(Duration::from_millis(750)).await;
                assert_eq!(snapshot(&f).await?, before);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            assert_eq!(
                run(
                    &f,
                    kind,
                    if race == "same" { 3 } else { 4 },
                    "other-actor",
                    None
                )
                .await?,
                ProvisionOutcome::Created
            );
            if race == "same" {
                live_state(&f, kind).await?;
            }
            let committed = snapshot(&f).await?;
            assert_eq!(
                future.await,
                if race == "same" {
                    Ok(ProvisionOutcome::AlreadyPresent)
                } else {
                    Err(kind.conflict())
                }
            );
            assert_eq!(snapshot(&f).await?, committed);
            let actors: Vec<String> =
                sqlx::query_scalar("SELECT actor FROM scheduler_audit WHERE action=$1")
                    .bind(kind.action())
                    .fetch_all(&f.pool)
                    .await?;
            assert_eq!(actors, vec!["other-actor"]);
            if race == "same" {
                let state:(i64,i64,String,String)=sqlx::query_as("SELECT c.pending_count,p.pending_count,p.mode,p.coordinator_owner FROM scheduler_capacity c CROSS JOIN scheduler_partitions p").fetch_one(&f.pool).await?;
                assert_eq!(state, (2, 2, "paused".into(), "owner".into()));
            }
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}
