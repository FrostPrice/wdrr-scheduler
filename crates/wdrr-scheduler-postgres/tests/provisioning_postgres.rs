mod support {
    pub mod postgres;
}

use std::time::Duration;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    NamespaceId, PartitionKey, ProviderId, ProviderLimits, SchedulerConfig, TenantId,
    UserRateLimit, UserRateScope, WdrConfig, Weight,
};
use wdrr_scheduler_postgres::{
    PartitionProvision, PostgresPartitionProvisioner, ProvisionError, ProvisionOutcome,
    migrate_postgres,
};

fn policy(max_pending: u64) -> PartitionProvision {
    policy_with_rates(
        max_pending,
        UserRateScope::TenantGlobal,
        Duration::from_millis(1),
        Duration::from_millis(1),
    )
}

fn policy_with_rates(
    max_pending: u64,
    scope: UserRateScope,
    user: Duration,
    provider: Duration,
) -> PartitionProvision {
    PartitionProvision::new(
        PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant-1").unwrap(),
            ProviderId::new("provider-1").unwrap(),
        ),
        Weight::new(1).unwrap(),
        SchedulerConfig::new(WdrConfig::new(2, 4, 4, 8).unwrap(), scope, 16).unwrap(),
        UserRateLimit::new(user).unwrap(),
        ProviderLimits::new(provider, 2).unwrap(),
        max_pending,
        2,
        1,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn partition_provisioning_is_audited_and_idempotent() -> Result<(), Box<dyn std::error::Error>>
{
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let provisioner = PostgresPartitionProvisioner::new(fixture.pool.clone());
    let initial = policy(3);

    assert_eq!(
        provisioner.provision(&initial, "").await,
        Err(ProvisionError::Invalid("audit actor"))
    );
    let (left, right) = tokio::join!(
        provisioner.provision(&initial, "operator-1"),
        provisioner.provision(&initial, "operator-2")
    );
    assert!(matches!(
        (left?, right?),
        (ProvisionOutcome::Created, ProvisionOutcome::AlreadyPresent)
            | (ProvisionOutcome::AlreadyPresent, ProvisionOutcome::Created)
    ));
    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        provisioner.provision(&initial, "operator-3").await?,
        ProvisionOutcome::AlreadyPresent
    );
    assert_eq!(
        provisioner.provision(&policy(4), "operator-2").await,
        Err(ProvisionError::ConflictingPartition)
    );

    let stored: (i64, i64, String, String) = sqlx::query_as(
        "SELECT max_pending, max_user_pending, user_rate_scope, mode FROM scheduler_partitions",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, (3, 2, "tenant".to_owned(), "paused".to_owned()));
    let audit: (i64, String, String) =
        sqlx::query_as("SELECT count(*) OVER (), actor, action FROM scheduler_audit")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(audit.0, 1);
    assert!(audit.1 == "operator-1" || audit.1 == "operator-2");
    assert_eq!(audit.2, "partition-provisioned");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn provisioning_rejects_unexportable_rate_defaults_before_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let provisioner = PostgresPartitionProvisioner::new(f.pool.clone());
    let huge = Duration::from_micros(300_000_000_000_000_000);
    let normal = Duration::from_millis(1);
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        for (user, provider, field) in [
            (huge, normal, "user start interval"),
            (normal, huge, "provider start interval"),
        ] {
            let invalid = policy_with_rates(3, scope, user, provider);
            assert_eq!(
                provisioner.provision(&invalid, "operator").await,
                Err(ProvisionError::Invalid(field))
            );
            let empty: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS (SELECT FROM scheduler_partitions) \
                 AND NOT EXISTS (SELECT FROM scheduler_user_rates) \
                 AND NOT EXISTS (SELECT FROM scheduler_audit)",
            )
            .fetch_one(&f.pool)
            .await?;
            assert!(empty);
        }
    }
    // A corrected request can create the same key. Only creation validates
    // slots against the current clock, so a conflicting retry stays a conflict.
    let valid = policy(3);
    assert_eq!(
        provisioner.provision(&valid, "operator").await?,
        ProvisionOutcome::Created
    );
    let conflict = policy_with_rates(3, UserRateScope::TenantGlobal, huge, normal);
    assert_eq!(
        provisioner.provision(&conflict, "operator").await,
        Err(ProvisionError::ConflictingPartition)
    );
    assert_eq!(
        provisioner.provision(&valid, "operator").await?,
        ProvisionOutcome::AlreadyPresent
    );
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audits, 1);
    Ok(())
}

#[test]
fn partition_policy_rejects_unrepresentable_or_inconsistent_limits() {
    let initial = policy(3);
    assert_eq!(initial.key().provider.as_str(), "provider-1");
    let key = initial.key().clone();
    let scheduler = SchedulerConfig::new(
        WdrConfig::new(2, 2, 4, 4).unwrap(),
        UserRateScope::ProviderOnly,
        16,
    )
    .unwrap();
    let rate = UserRateLimit::new(Duration::from_millis(1)).unwrap();
    let provider = ProviderLimits::new(Duration::from_millis(1), 2).unwrap();
    assert_eq!(
        PartitionProvision::new(
            key.clone(),
            Weight::new(3).unwrap(),
            scheduler,
            rate,
            provider,
            3,
            2,
            1
        )
        .unwrap_err(),
        ProvisionError::Invalid("default weight")
    );
    assert_eq!(
        PartitionProvision::new(
            key.clone(),
            Weight::new(1).unwrap(),
            scheduler,
            rate,
            provider,
            0,
            2,
            1
        )
        .unwrap_err(),
        ProvisionError::Invalid("partition pending capacity")
    );
    assert_eq!(
        PartitionProvision::new(
            key,
            Weight::new(1).unwrap(),
            scheduler,
            rate,
            provider,
            3,
            2,
            3
        )
        .unwrap_err(),
        ProvisionError::Invalid("unstarted capacity")
    );
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn display_aliases_are_optional_scoped_and_independent_of_queue_identity()
-> Result<(), Box<dyn std::error::Error>> {
    use std::{num::NonZeroU16, time::SystemTime};
    use wdrr_scheduler_core::{
        ActiveQueueInspectionRepository, ActiveQueuePage, ActorId, AdmissionOutcome,
        AdmissionRepository, ApplicationReferenceId, DisplayAlias, EffectiveUserId, InspectionPage,
        InspectionRepository, JobCost, JobId, JobPayload, NewJob,
        PartitionHealthInspectionRepository, QueueDispatchInspectionRepository,
    };
    use wdrr_scheduler_postgres::{
        DisplayAliasUpdate, GlobalCapacityProvision, PostgresAdmissionRepository,
        PostgresCapacityProvisioner, PostgresDisplayAliasRepository, PostgresInspectionRepository,
    };

    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let provider_alias = DisplayAlias::new("Email delivery")?;
    let shared_alias = DisplayAlias::new("Billing imports")?;
    let actor = ActorId::new("synthetic-operator")?;
    let provision = policy(8).with_display_alias(provider_alias.clone());
    let partition = provision.key();
    let provisioner = PostgresPartitionProvisioner::new(fixture.pool.clone());
    assert_eq!(
        provisioner.provision(&provision, actor.as_str()).await?,
        ProvisionOutcome::Created
    );
    assert_eq!(
        provisioner.provision(&provision, actor.as_str()).await?,
        ProvisionOutcome::AlreadyPresent
    );
    PostgresCapacityProvisioner::new(fixture.pool.clone())
        .provision(GlobalCapacityProvision::new(8)?, actor.as_str())
        .await?;

    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    let job = |id: &str, user: &str| -> Result<NewJob, Box<dyn std::error::Error>> {
        Ok(NewJob {
            id: JobId::new(id)?,
            partition: partition.clone(),
            effective_user: EffectiveUserId::new(user)?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(id)?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::MIN,
                bytes: vec![],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        })
    };
    let first = job("one", "0c793b96-66de-44a2-af86-245f066c68e4")?;
    let second = job("two", "0dfb571c-ca4b-4b9a-b222-f6f08d615653")?;
    let third = job("three", "no-alias")?;
    assert_eq!(
        admission
            .admit_with_user_alias(&first, &shared_alias)
            .await?,
        AdmissionOutcome::Accepted
    );
    assert_eq!(
        admission.admit(&first).await?,
        AdmissionOutcome::AlreadyPresent
    );
    admission
        .admit_with_user_alias(&second, &shared_alias)
        .await?;
    admission.admit(&third).await?;

    let inspection = PostgresInspectionRepository::new(fixture.pool.clone());
    let providers = inspection
        .partitions(&InspectionPage::new(None, 1)?.with_provider_match(provider_alias.clone()))
        .await?;
    assert_eq!(providers[0].key, *partition);
    assert_eq!(
        inspection
            .partition_health(partition)
            .await?
            .unwrap()
            .partition
            .display_alias,
        Some(provider_alias)
    );
    let page = inspection
        .active_queues(
            partition,
            &ActiveQueuePage::new(None, 1)?.with_user_match(shared_alias.clone()),
        )
        .await?
        .unwrap();
    assert_eq!(page.queues[0].effective_user, first.effective_user);
    let page = inspection
        .active_queues(
            partition,
            &ActiveQueuePage::new(page.next_after_ring_position, 1)?.with_user_match(shared_alias),
        )
        .await?
        .unwrap();
    assert_eq!(page.queues[0].effective_user, second.effective_user);
    assert_eq!(page.next_after_ring_position, None);
    assert!(
        inspection
            .user_queue(partition, &third.effective_user)
            .await?
            .unwrap()
            .display_alias
            .is_none()
    );

    sqlx::raw_sql(include_str!(
        "../migrations/20261211160000_add_display_aliases.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    migrate_postgres(&fixture.pool).await?;
    let before = inspection
        .user_queue(partition, &first.effective_user)
        .await?
        .unwrap();
    let aliases = PostgresDisplayAliasRepository::new(fixture.pool.clone());
    let renamed = DisplayAlias::new("Imports")?;
    assert_eq!(
        aliases
            .set_user_alias(partition, &first.effective_user, Some(&renamed), &actor)
            .await?,
        DisplayAliasUpdate::Updated
    );
    assert_eq!(
        aliases
            .set_user_alias(partition, &first.effective_user, Some(&renamed), &actor)
            .await?,
        DisplayAliasUpdate::Unchanged
    );
    let after = inspection
        .queue_dispatch(partition, &first.effective_user)
        .await?
        .unwrap()
        .queue;
    assert_eq!(
        after,
        wdrr_scheduler_core::UserQueueSummary {
            display_alias: Some(renamed),
            ..before
        }
    );
    assert_eq!(
        aliases.set_provider_alias(partition, None, &actor).await?,
        DisplayAliasUpdate::Updated
    );
    assert!(
        inspection
            .partition(partition)
            .await?
            .unwrap()
            .display_alias
            .is_none()
    );
    assert_eq!(
        aliases
            .set_user_alias(partition, &EffectiveUserId::new("missing")?, None, &actor)
            .await?,
        DisplayAliasUpdate::Missing
    );
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action LIKE '%-display-alias-set'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit_count, 2);
    fixture.reject_audit_inserts().await?;
    assert!(
        aliases
            .set_user_alias(partition, &first.effective_user, None, &actor)
            .await
            .is_err()
    );
    assert_eq!(
        inspection
            .user_queue(partition, &first.effective_user)
            .await?,
        Some(after)
    );
    Ok(())
}
