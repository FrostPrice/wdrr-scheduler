mod support {
    pub mod postgres;
    pub mod release;
    pub mod transaction_retry;
}
use sqlx::Row;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::{
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::{
    ActorId, AuditAcknowledgement, AuditDestinationId, AuditExportError, AuditExportIdentity,
    AuditExportLease, AuditExportRepository, AuditGeneration, AuditId, AuditReceipt,
    AuditRecordLimit, AuditReportingCommand, AuditReportingRepository, AuditSourceId, ErrorCode,
};
use wdrr_scheduler_postgres::{PostgresAuditReportingRepository, migrate_postgres};

fn command() -> AuditReportingCommand {
    AuditReportingCommand {
        identity: AuditExportIdentity {
            source: AuditSourceId::new("synthetic-source").unwrap(),
            destination: AuditDestinationId::new("synthetic-reporting").unwrap(),
        },
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("enable").unwrap(),
    }
}
fn lease() -> AuditExportLease {
    AuditExportLease::new(Duration::from_secs(60)).unwrap()
}
fn limit() -> AuditRecordLimit {
    AuditRecordLimit::new(AuditRecordLimit::MAX_BYTES).unwrap()
}
async fn seed(
    f: &PostgresFixture,
) -> Result<PostgresAuditReportingRepository, Box<dyn std::error::Error>> {
    migrate_postgres(&f.pool).await?;
    let repo = PostgresAuditReportingRepository::new(f.pool.clone());
    repo.configure(&command()).await?;
    Ok(repo)
}
async fn deliveries(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT jsonb_agg(d ORDER BY audit_id)::text FROM scheduler_audit_reporting_deliveries d",
    )
    .fetch_one(&f.pool)
    .await
}
async fn expire(f: &PostgresFixture, id: AuditId) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE audit_id=$1")
        .bind(id.get() as i64).execute(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_and_ack_enforce_identity_generation_live_lease_and_idempotent_receipt()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let repo = PostgresAuditReportingRepository::new(f.pool.clone());
    let identity = command().identity;
    let fake = AuditReceipt {
        audit_id: AuditId::new(999)?,
        generation: AuditGeneration::new(1)?,
    };
    assert_eq!(
        repo.claim(&identity, lease(), limit()).await,
        Err(AuditExportError::NotConfigured)
    );
    assert_eq!(
        repo.acknowledge(&identity, &fake).await,
        Err(AuditExportError::NotConfigured)
    );
    repo.configure(&command()).await?;
    let saved = deliveries(&f).await?;
    for wrong in [
        AuditExportIdentity {
            source: AuditSourceId::new("other")?,
            ..identity.clone()
        },
        AuditExportIdentity {
            destination: AuditDestinationId::new("other")?,
            ..identity.clone()
        },
    ] {
        assert_eq!(
            repo.claim(&wrong, lease(), limit()).await,
            Err(AuditExportError::IdentityMismatch)
        );
        assert_eq!(
            repo.acknowledge(&wrong, &fake).await,
            Err(AuditExportError::IdentityMismatch)
        );
        assert_eq!(deliveries(&f).await?, saved);
    }
    let scheduling = snapshot(&f).await?;
    let first = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(first.receipt.audit_id, first.record.id());
    assert_eq!(first.receipt.generation.get(), 1);
    assert!(first.lease_expires_at > first.record.created_at());
    assert!(repo.claim(&identity, lease(), limit()).await?.is_none());
    assert_eq!(
        repo.acknowledge(&identity, &fake).await?,
        AuditAcknowledgement::Stale
    );
    let forged = AuditReceipt {
        generation: AuditGeneration::new(2)?,
        ..first.receipt
    };
    assert_eq!(
        repo.acknowledge(&identity, &forged).await?,
        AuditAcknowledgement::Stale
    );
    expire(&f, first.record.id()).await?;
    assert_eq!(
        repo.acknowledge(&identity, &first.receipt).await?,
        AuditAcknowledgement::Stale
    );
    let next = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(next.record, first.record);
    assert_eq!(next.receipt.generation.get(), 2);
    assert_eq!(
        repo.acknowledge(&identity, &first.receipt).await?,
        AuditAcknowledgement::Stale
    );
    let (one, two) = tokio::join!(
        repo.acknowledge(&identity, &next.receipt),
        repo.acknowledge(&identity, &next.receipt)
    );
    let outcomes = [one?, two?];
    assert!(outcomes.contains(&AuditAcknowledgement::Acknowledged));
    assert!(outcomes.contains(&AuditAcknowledgement::AlreadyAcknowledged));
    let saved = deliveries(&f).await?;
    assert_eq!(
        repo.acknowledge(&identity, &next.receipt).await?,
        AuditAcknowledgement::AlreadyAcknowledged
    );
    assert_eq!(deliveries(&f).await?, saved);
    assert_eq!(snapshot(&f).await?, scheduling);
    assert!(repo.claim(&identity, lease(), limit()).await?.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn concurrent_claims_skip_locked_rows_and_exhausted_generations_do_not_wrap()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    let ids:Vec<i64>=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action) SELECT 'global','operator','synthetic-event' FROM generate_series(1,3) RETURNING audit_id").fetch_all(&f.pool).await?;
    let mut locked = f.pool.begin().await?;
    let blocked:i64=sqlx::query_scalar("SELECT audit_id FROM scheduler_audit_reporting_deliveries ORDER BY audit_id LIMIT 1 FOR UPDATE").fetch_one(&mut *locked).await?;
    let (one, two) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            repo.claim(&identity, lease(), limit()),
            repo.claim(&identity, lease(), limit())
        )
    })
    .await?;
    let one = one?.unwrap();
    let two = two?.unwrap();
    assert_ne!(one.record.id(), two.record.id());
    assert_ne!(one.record.id().get(), blocked as u64);
    assert_ne!(two.record.id().get(), blocked as u64);
    locked.rollback().await?;
    let original = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(original.record.id().get(), blocked as u64);
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET generation=9223372036854775807 WHERE audit_id=$1").bind(ids[2]).execute(&f.pool).await?;
    assert!(repo.claim(&identity, lease(), limit()).await?.is_none());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT generation FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1"
        )
        .bind(ids[2])
        .fetch_one(&f.pool)
        .await?,
        i64::MAX
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn byte_cap_is_checked_in_database_and_refusal_preserves_claim_state()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    let saved = deliveries(&f).await?;
    let id: i64 = sqlx::query_scalar("SELECT min(audit_id) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    let row = sqlx::query(include_str!("../src/audit_reporting/sql/record_v1.sql"))
        .bind(id)
        .bind(1_i64)
        .fetch_one(&f.pool)
        .await?;
    assert!(row.try_get::<bool, _>("valid")?);
    assert!(row.try_get::<i64, _>("body_bytes")? > 1);
    assert_eq!(row.try_get::<Option<String>, _>("body")?, None);
    assert_eq!(
        repo.claim(&identity, lease(), AuditRecordLimit::new(1)?)
            .await,
        Err(AuditExportError::RecordTooLarge {
            audit_id: AuditId::new(id as u64)?
        })
    );
    assert_eq!(deliveries(&f).await?, saved);
    let first = repo.claim(&identity, lease(), limit()).await?.unwrap();
    let bytes = first.record.body().len();
    expire(&f, first.record.id()).await?;
    let saved = deliveries(&f).await?;
    // Pause pool cleanup after refusal. A rollback queued by Drop would
    // make the immediate retry skip the locked row and report no work.
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    let gated = PostgresAuditReportingRepository::new(pool);
    let refused = gated
        .claim(&identity, lease(), AuditRecordLimit::new(bytes - 1)?)
        .await;
    let unchanged = deliveries(&f).await?;
    let exact = repo
        .claim(&identity, lease(), AuditRecordLimit::new(bytes)?)
        .await;
    cleanup.add_permits(2);
    assert_eq!(
        refused,
        Err(AuditExportError::RecordTooLarge {
            audit_id: first.record.id()
        })
    );
    assert_eq!(unchanged, saved);
    let exact = exact?.expect("refusal releases the row before returning");
    assert_eq!(exact.record, first.record);
    repo.acknowledge(&identity, &exact.receipt).await?;
    let huge:i64=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action,reason) VALUES('global','operator','synthetic-event',$1) RETURNING audit_id")
        .bind("é".repeat(AuditRecordLimit::MAX_BYTES)).fetch_one(&f.pool).await?;
    let saved = deliveries(&f).await?;
    assert_eq!(
        repo.claim(&identity, lease(), limit()).await,
        Err(AuditExportError::RecordTooLarge {
            audit_id: AuditId::new(huge as u64)?
        })
    );
    assert_eq!(deliveries(&f).await?, saved);
    Ok(())
}

async fn session_format(f: &PostgresFixture, zone: &str) -> Result<(), sqlx::Error> {
    let mut connections = Vec::new();
    // Hold all fixture connections so every later acquisition has these settings.
    for _ in 0..4 {
        connections.push(f.pool.acquire().await?);
    }
    for conn in &mut connections {
        sqlx::query(
            "SELECT set_config('TimeZone',$1,false),set_config('DateStyle','SQL, DMY',false)",
        )
        .bind(zone)
        .execute(&mut **conn)
        .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn explicit_json_preserves_wide_values_scope_utf8_and_microseconds_without_future_columns()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    let config = repo.claim(&identity, lease(), limit()).await?.unwrap();
    repo.acknowledge(&identity, &config.receipt).await?;
    let columns:Vec<String>=sqlx::query_scalar("SELECT attname::text FROM pg_attribute WHERE attrelid='scheduler_audit'::regclass AND attnum>0 AND NOT attisdropped ORDER BY attname").fetch_all(&f.pool).await?;
    sqlx::query("ALTER TABLE scheduler_audit ADD COLUMN future_private_body bytea DEFAULT decode('70726976617465','hex')").execute(&f.pool).await?;
    let id:i64=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,namespace,effective_user,actor,action,reason,user_rate_scope,previous_user_interval_us,corrected_user_interval_us,previous_user_rate_version,corrected_user_rate_version,previous_user_next_slot_at,corrected_user_next_slot_at,user_rate_last_start_at,created_at) VALUES('user-rate','synthetic','user','opérateur','user-rate-changed',$1,'namespace',9007199254740992,9007199254740993,9007199254740992,9007199254740993,'2026-12-07 10:11:12.123456+03','2026-12-07 11:11:12.654321+03','2026-12-07 09:11:12.000001+03','2026-12-07 10:11:12.123456+03') RETURNING audit_id")
        .bind("synthetic \"reason\"\nwith unicode é").fetch_one(&f.pool).await?;
    session_format(&f, "Pacific/Chatham").await?;
    let first = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(first.record.id().get(), id as u64);
    let body: serde_json::Value = serde_json::from_slice(first.record.body())?;
    let mut keys: Vec<_> = body
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| k.as_str() != "schema_version")
        .cloned()
        .collect();
    keys.sort();
    assert_eq!(keys, columns);
    assert_eq!(body["schema_version"], 1);
    assert_eq!(body["audit_id"], id.to_string());
    assert_eq!(body["scope"], "user-rate");
    assert_eq!(body["namespace"], "synthetic");
    assert!(body["tenant"].is_null());
    assert!(body["provider"].is_null());
    assert_eq!(body["user_rate_scope"], "namespace");
    assert_eq!(body["effective_user"], "user");
    assert_eq!(body["actor"], "opérateur");
    assert_eq!(body["reason"], "synthetic \"reason\"\nwith unicode é");
    assert_eq!(body["previous_user_interval_us"], "9007199254740992");
    assert_eq!(body["corrected_user_interval_us"], "9007199254740993");
    assert_eq!(body["previous_user_rate_version"], "9007199254740992");
    assert_eq!(body["corrected_user_rate_version"], "9007199254740993");
    assert_eq!(body["created_at"], "2026-12-07T07:11:12.123456Z");
    assert_eq!(
        body["corrected_user_next_slot_at"],
        "2026-12-07T08:11:12.654321Z"
    );
    assert_eq!(
        body["user_rate_last_start_at"],
        "2026-12-07T06:11:12.000001Z"
    );
    assert!(body.get("future_private_body").is_none());
    assert!(body.get("lease_token").is_none());
    expire(&f, first.record.id()).await?;
    session_format(&f, "America/Sao_Paulo").await?;
    let replay = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(replay.record, first.record);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn noncanonical_timestamps_refuse_claim_without_receipt_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    for value in ["infinity", "-infinity", "0001-01-01 BC", "10000-01-01 AD"] {
        sqlx::query("UPDATE scheduler_audit SET created_at=$1::text::timestamptz")
            .bind(value)
            .execute(&f.pool)
            .await?;
        let before = deliveries(&f).await?;
        assert_eq!(
            repo.claim(&identity, lease(), limit()).await,
            Err(AuditExportError::InconsistentState)
        );
        assert_eq!(deliveries(&f).await?, before);
    }
    sqlx::query("UPDATE scheduler_audit SET created_at='0001-01-01 00:00:00+00'::timestamptz")
        .execute(&f.pool)
        .await?;
    let accepted = repo.claim(&identity, lease(), limit()).await?.unwrap();
    let body: serde_json::Value = serde_json::from_slice(accepted.record.body())?;
    assert_eq!(body["created_at"], "0001-01-01T00:00:00.000000Z");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn late_lower_audit_commit_is_delivered_after_a_higher_id_was_acknowledged()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    let config = repo.claim(&identity, lease(), limit()).await?.unwrap();
    repo.acknowledge(&identity, &config.receipt).await?;
    let mut late = f.pool.begin().await?;
    let low:i64=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','operator','synthetic-low') RETURNING audit_id").fetch_one(&mut *late).await?;
    let high:i64=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','operator','synthetic-high') RETURNING audit_id").fetch_one(&f.pool).await?;
    let first = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(first.record.id().get(), high as u64);
    repo.acknowledge(&identity, &first.receipt).await?;
    assert!(repo.claim(&identity, lease(), limit()).await?.is_none());
    late.commit().await?;
    let second = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(second.record.id().get(), low as u64);
    repo.acknowledge(&identity, &second.receipt).await?;
    assert!(repo.claim(&identity, lease(), limit()).await?.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_and_ack_retry_only_known_aborts_and_preserve_original_generation_receipts()
-> Result<(), Box<dyn std::error::Error>> {
    for stage in ["claim", "ack"] {
        for (sqlstate, retry) in [
            ("40001", true),
            ("40P01", true),
            ("23505", true),
            ("40001", false),
        ] {
            let f = PostgresFixture::start().await?;
            let base = seed(&f).await?;
            let identity = command().identity;
            let delivery = if stage == "ack" {
                base.claim(&identity, lease(), limit()).await?
            } else {
                None
            };
            inject(&f, "audit-reporting", sqlstate, 1).await?;
            let before = deliveries(&f).await?;
            let samples = Arc::new(Samples::default());
            let repo = if retry {
                PostgresAuditReportingRepository::with_transaction_retry(
                    f.pool.clone(),
                    policy(samples.clone(), 2, Duration::from_millis(1)),
                )
            } else {
                base
            };
            let result = if let Some(delivery) = delivery {
                repo.acknowledge(&identity, &delivery.receipt)
                    .await
                    .map(|r| assert_eq!(r, AuditAcknowledgement::Acknowledged))
            } else {
                repo.claim(&identity, lease(), limit())
                    .await
                    .map(|d| assert_eq!(d.unwrap().receipt.generation.get(), 1))
            };
            if retry && sqlstate != "23505" {
                result?;
                assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
            } else {
                assert_eq!(result, Err(AuditExportError::Unavailable));
                assert_eq!(deliveries(&f).await?, before);
                assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
            }
            assert_eq!(
                calls(&f).await?,
                if retry && sqlstate != "23505" { 2 } else { 1 }
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expired_retry_rejoins_behind_waiting_intents_with_stable_ties()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let repo = seed(&fixture).await?;
    let identity = command().identity;
    let ids: Vec<i64> = sqlx::query_scalar(
        "INSERT INTO scheduler_audit(scope,actor,action) \
         SELECT 'global','operator','synthetic-event' FROM generate_series(1,2) RETURNING audit_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    let first = repo.claim(&identity, lease(), limit()).await?.unwrap();
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET lease_expires_at=clock_timestamp() WHERE audit_id=$1")
        .bind(first.record.id().get() as i64).execute(&fixture.pool).await?;
    for id in ids {
        let next = repo.claim(&identity, lease(), limit()).await?.unwrap();
        assert_eq!(next.record.id().get(), id as u64);
    }
    let retry = repo.claim(&identity, lease(), limit()).await?.unwrap();
    assert_eq!(retry.record, first.record);
    assert_eq!(retry.receipt.generation.get(), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn stale_and_committed_audit_receipts_do_not_wait_for_a_delivery_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    let repo = seed(&f).await?;
    let identity = command().identity;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    sqlx::query("SET lock_timeout='200ms'")
        .execute(&pool)
        .await?;
    let delayed = PostgresAuditReportingRepository::new(pool);
    let original = repo
        .claim(&identity, lease(), limit())
        .await?
        .unwrap()
        .receipt;
    expire(&f, original.audit_id).await?;
    let mut receipt = original;
    for phase in ["expired", "superseded", "published"] {
        if phase == "superseded" {
            receipt = repo
                .claim(&identity, lease(), limit())
                .await?
                .unwrap()
                .receipt;
            assert_ne!(receipt.generation, original.generation);
        }
        if phase == "published" {
            assert_eq!(
                repo.acknowledge(&identity, &receipt).await?,
                AuditAcknowledgement::Acknowledged
            );
        }
        let saved = deliveries(&f).await?;
        let mut blocker = f.pool.begin().await?;
        sqlx::query(
            "SELECT 1 FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1 FOR UPDATE",
        )
        .bind(original.audit_id.get() as i64)
        .fetch_one(&mut *blocker)
        .await?;
        assert_eq!(
            delayed.acknowledge(&identity, &original).await?,
            AuditAcknowledgement::Stale,
            "{phase}"
        );
        if phase == "published" {
            assert_eq!(
                delayed.acknowledge(&identity, &receipt).await?,
                AuditAcknowledgement::AlreadyAcknowledged
            );
        }
        blocker.commit().await?;
        assert_eq!(deliveries(&f).await?, saved);
    }
    Ok(())
}
