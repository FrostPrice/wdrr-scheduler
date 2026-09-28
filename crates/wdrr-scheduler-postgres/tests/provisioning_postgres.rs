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
    PartitionProvision::new(
        PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant-1").unwrap(),
            ProviderId::new("provider-1").unwrap(),
        ),
        Weight::new(1).unwrap(),
        SchedulerConfig::new(
            WdrConfig::new(2, 4, 4, 8).unwrap(),
            UserRateScope::TenantGlobal,
            16,
        )
        .unwrap(),
        UserRateLimit::new(Duration::from_millis(1)).unwrap(),
        ProviderLimits::new(Duration::from_millis(1), 2).unwrap(),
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
