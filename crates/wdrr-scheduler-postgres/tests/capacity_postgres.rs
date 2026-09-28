mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;
use wdrr_scheduler_postgres::{
    GlobalCapacityProvision, PostgresCapacityProvisioner, ProvisionError, ProvisionOutcome,
    migrate_postgres,
};

#[test]
fn global_capacity_requires_a_positive_database_limit() {
    assert_eq!(
        GlobalCapacityProvision::new(0),
        Err(ProvisionError::Invalid("global pending capacity"))
    );
    assert_eq!(
        GlobalCapacityProvision::new(i64::MAX as u64 + 1),
        Err(ProvisionError::Invalid("global pending capacity"))
    );
    assert_eq!(GlobalCapacityProvision::new(3).unwrap().max_pending(), 3);
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn capacity_provisioning_is_audited_and_preserves_pending_state()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let provisioner = PostgresCapacityProvisioner::new(fixture.pool.clone());
    let capacity = GlobalCapacityProvision::new(3)?;

    assert_eq!(
        provisioner.provision(capacity, "").await,
        Err(ProvisionError::Invalid("audit actor"))
    );
    let (left, right) = tokio::join!(
        provisioner.provision(capacity, "operator-1"),
        provisioner.provision(capacity, "operator-2")
    );
    assert!(matches!(
        (left?, right?),
        (ProvisionOutcome::Created, ProvisionOutcome::AlreadyPresent)
            | (ProvisionOutcome::AlreadyPresent, ProvisionOutcome::Created)
    ));

    sqlx::query("UPDATE scheduler_capacity SET pending_count = 2")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        provisioner.provision(capacity, "operator-3").await?,
        ProvisionOutcome::AlreadyPresent
    );
    assert_eq!(
        provisioner
            .provision(GlobalCapacityProvision::new(4)?, "operator-3")
            .await,
        Err(ProvisionError::ConflictingCapacity)
    );
    let stored: (i64, i64) =
        sqlx::query_as("SELECT pending_count, max_pending FROM scheduler_capacity")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(stored, (2, 3));

    let audit: (i64, String, Option<String>, String) =
        sqlx::query_as("SELECT count(*) OVER (), scope, namespace, action FROM scheduler_audit")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(
        audit,
        (1, "global".into(), None, "capacity-provisioned".into())
    );
    Ok(())
}
