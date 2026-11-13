mod support {
    pub mod postgres;
}
use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
fn scope(job: &str) -> JobInspectionScope {
    JobInspectionScope {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        job_id: JobId::new(job).unwrap(),
    }
}
async fn seed(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (100)")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES ('sample','tenant','provider',1,'provider',1,1,1,1,1,16,100,10,1,2,1)").execute(&f.pool).await?;
    for id in ["known", "empty"] {
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&NewJob {
                id: JobId::new(id)?,
                partition: scope(id).partition,
                effective_user: EffectiveUserId::new("user")?,
                original_user: None,
                application_reference: ApplicationReferenceId::new("request")?,
                cost: JobCost::new(1)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![9],
                },
                expires_at: SystemTime::now() + Duration::from_secs(3600),
            })
            .await?;
    }
    for version in [1_i64, 3, 7, 9] {
        sqlx::query("INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body) VALUES ($1,'known',$2,'job.updated',1,$3)").bind(format!("delivery-{version}")).bind(version).bind(b"synthetic-body".to_vec()).execute(&f.pool).await?;
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn identity_predicates_hide_other_scopes_before_decoding()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let r = PostgresInspectionRepository::new(f.pool.clone());
    let page = DeliveryInspectionPage::new(None, 1)?;
    assert_eq!(
        r.scoped_job(&scope("known")).await?.unwrap().id.as_str(),
        "known"
    );
    let mut wrong = vec![scope("missing")];
    let mut s = scope("known");
    s.partition.namespace = NamespaceId::new("other")?;
    wrong.push(s);
    let mut s = scope("known");
    s.partition.tenant = TenantId::new("other")?;
    wrong.push(s);
    let mut s = scope("known");
    s.partition.provider = ProviderId::new("other")?;
    wrong.push(s);
    let mut s = scope("known");
    s.effective_user = EffectiveUserId::new("other")?;
    wrong.push(s);
    // Invalid delivery metadata in the real owner's scope must not leak through
    // a global job read or a decoder that precedes the identity predicates.
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=0,claim_expires_at=clock_timestamp() WHERE job_id='known'").execute(&f.pool).await?;
    for s in wrong {
        assert_eq!(r.scoped_job(&s).await?, None);
        assert_eq!(r.scoped_job_deliveries(&s, &page).await?, None);
    }
    assert_eq!(
        r.scoped_job_deliveries(&scope("known"), &page).await,
        Err(InspectionError::InconsistentState)
    );
    assert_eq!(
        r.scoped_job_deliveries(&scope("empty"), &page).await?,
        Some(JobDeliverySnapshot {
            deliveries: vec![],
            next_after_transition_version: None
        })
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pages_are_bounded_exact_and_observe_later_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let r = PostgresInspectionRepository::new(f.pool.clone());
    let s = scope("known");
    let first = r
        .scoped_job_deliveries(&s, &DeliveryInspectionPage::new(None, 2)?)
        .await?
        .unwrap();
    assert_eq!(
        first
            .deliveries
            .iter()
            .map(|d| d.transition_version.get())
            .collect::<Vec<_>>(),
        [1, 3]
    );
    assert_eq!(
        first.next_after_transition_version,
        Some(TransitionVersion::new(3)?)
    );
    assert!(
        first
            .deliveries
            .iter()
            .all(|d| d.observed_at == first.deliveries[0].observed_at)
    );
    let final_page = r
        .scoped_job_deliveries(
            &s,
            &DeliveryInspectionPage::new(first.next_after_transition_version, 2)?,
        )
        .await?
        .unwrap();
    assert_eq!(final_page.deliveries.len(), 2);
    assert_eq!(final_page.next_after_transition_version, None);
    sqlx::query("INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body) VALUES ('later','known',11,'job.updated',1,''::bytea)").execute(&f.pool).await?;
    let changed = r
        .scoped_job_deliveries(
            &s,
            &DeliveryInspectionPage::new(first.next_after_transition_version, 2)?,
        )
        .await?
        .unwrap();
    assert_eq!(
        changed.next_after_transition_version,
        Some(TransitionVersion::new(9)?)
    );
    let last = r
        .scoped_job_deliveries(
            &s,
            &DeliveryInspectionPage::new(changed.next_after_transition_version, 100)?,
        )
        .await?
        .unwrap();
    assert_eq!(last.deliveries[0].transition_version.get(), 11);
    assert_eq!(last.next_after_transition_version, None);
    let empty = r
        .scoped_job_deliveries(
            &s,
            &DeliveryInspectionPage::new(Some(TransitionVersion::new(i64::MAX as u64)?), 1)?,
        )
        .await?
        .unwrap();
    assert!(empty.deliveries.is_empty());
    assert_eq!(empty.next_after_transition_version, None);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn corrupt_lookahead_does_not_hide_a_valid_page() -> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let r = PostgresInspectionRepository::new(f.pool.clone());
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=0,claim_expires_at=clock_timestamp() WHERE transition_version=3").execute(&f.pool).await?;
    let page = r
        .scoped_job_deliveries(&scope("known"), &DeliveryInspectionPage::new(None, 1)?)
        .await?
        .unwrap();
    assert_eq!(page.deliveries.len(), 1);
    assert_eq!(
        page.next_after_transition_version,
        Some(TransitionVersion::new(1)?)
    );
    assert_eq!(
        r.scoped_job_deliveries(
            &scope("known"),
            &DeliveryInspectionPage::new(page.next_after_transition_version, 1)?
        )
        .await,
        Err(InspectionError::InconsistentState)
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scoped_reads_do_not_write_or_wait_for_normal_writer_locks()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|c, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(&mut *c)
                    .await?;
                sqlx::query("SET statement_timeout='1s'").execute(c).await?;
                Ok(())
            })
        })
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs WHERE job_id='known' FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    sqlx::query("SELECT 1 FROM scheduler_outbox WHERE job_id='known' FOR UPDATE")
        .fetch_all(&mut *writer)
        .await?;
    let r = PostgresInspectionRepository::new(pool.clone());
    assert!(r.scoped_job(&scope("known")).await?.unwrap().is_queue_head);
    assert_eq!(
        r.scoped_job_deliveries(&scope("known"), &DeliveryInspectionPage::new(None, 100)?)
            .await?
            .unwrap()
            .deliveries
            .len(),
        4
    );
    writer.rollback().await?;
    let counts:(i64,i64,i64,i64)=sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity),(SELECT pending_count FROM scheduler_partitions),(SELECT count(*) FROM scheduler_audit),(SELECT count(*) FROM scheduler_outbox)").fetch_one(&f.pool).await?;
    assert_eq!(counts, (2, 2, 0, 4));
    pool.close().await;
    assert_eq!(
        r.scoped_job(&scope("known")).await,
        Err(InspectionError::Unavailable)
    );
    assert_eq!(
        r.scoped_job_deliveries(&scope("known"), &DeliveryInspectionPage::new(None, 1)?)
            .await,
        Err(InspectionError::Unavailable)
    );
    Ok(())
}
