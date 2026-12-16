mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    AdmissionRepository, ApplicationReferenceId, EffectiveUserId, InspectionError, InspectionPage,
    InspectionRepository, JobCost, JobId, JobPayload, NamespaceId, NewJob, PartitionKey,
    PartitionMode, ProviderId, StoredJobState, TenantId, UserRateScope,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresInspectionRepository, migrate_postgres,
};

fn partition(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant-1").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}

fn job(id: &str) -> NewJob {
    NewJob {
        id: JobId::new(id).unwrap(),
        partition: partition("provider-a"),
        effective_user: EffectiveUserId::new("user-1").unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request-1").unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn inspection_reads_bounded_partition_pages_and_current_fifo_head()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    for provider in ["provider-a", "provider-b", "provider-c"] {
        sqlx::query(
            "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
             user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
             max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
             provider_start_interval_us, max_in_flight, max_unstarted) \
             VALUES ('sample', 'tenant-1', $1, 2, 'tenant', 1000, 1, 2, 2, 2, 16, 10, 10, 1000, 2, 1)",
        )
        .bind(provider)
        .execute(&fixture.pool)
        .await?;
    }
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    admission.admit(&job("job-1")).await?;
    admission.admit(&job("job-2")).await?;
    let inspection = PostgresInspectionRepository::new(fixture.pool.clone());

    let first = inspection
        .partitions(&InspectionPage::new(None, 2)?)
        .await?;
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].key, partition("provider-a"));
    assert_eq!(first[1].key, partition("provider-b"));
    assert_eq!(first[0].pending_count, 2);
    assert_eq!(first[0].mode, PartitionMode::Active);
    assert_eq!(first[0].user_rate_scope, UserRateScope::TenantGlobal);
    let second = inspection
        .partitions(&InspectionPage::new(Some(first[1].key.clone()), 2)?)
        .await?;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].key, partition("provider-c"));
    assert_eq!(inspection.partition(&partition("missing")).await?, None);

    sqlx::query("UPDATE scheduler_partitions SET display_alias='provider-b'")
        .execute(&fixture.pool)
        .await?;
    let filter = wdrr_scheduler_core::DisplayAlias::new("provider-b")?;
    let matches = inspection
        .partitions(&InspectionPage::new(None, 2)?.with_provider_match(filter.clone()))
        .await?;
    assert_eq!(
        matches.iter().map(|p| &p.key).collect::<Vec<_>>(),
        [&partition("provider-a"), &partition("provider-b")]
    );
    let rest = inspection
        .partitions(
            &InspectionPage::new(Some(matches[1].key.clone()), 2)?.with_provider_match(filter),
        )
        .await?;
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].key, partition("provider-c"));

    let user = EffectiveUserId::new("user-1")?;
    let queue = inspection
        .user_queue(&partition("provider-a"), &user)
        .await?
        .unwrap();
    assert_eq!(queue.pending_count, 2);
    assert_eq!(queue.head.as_ref().unwrap().id.as_str(), "job-1");
    assert_eq!(queue.head.as_ref().unwrap().sequence, 1);
    assert_eq!(queue.head.as_ref().unwrap().state, StoredJobState::Pending);
    assert_eq!(
        inspection
            .user_queue(&partition("provider-b"), &user)
            .await?,
        None
    );

    // A direct write simulates broken head maintenance; the read must not
    // describe a terminal job as a claimable FIFO head.
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'job-1'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        inspection.user_queue(&partition("provider-a"), &user).await,
        Err(InspectionError::InconsistentState)
    );
    Ok(())
}
