mod support {
    pub mod postgres;
    pub mod transaction_retry;
}
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::{
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy},
};
use wdrr_scheduler_core::{
    ActorId, AuditBackfillLimit, AuditDestinationId, AuditExportError, AuditExportIdentity,
    AuditReportingCommand, AuditReportingOutcome, AuditReportingRepository, AuditSourceId,
    ErrorCode,
};
use wdrr_scheduler_postgres::{PostgresAuditReportingRepository, migrate_postgres};

fn command(source: &str) -> AuditReportingCommand {
    AuditReportingCommand {
        identity: AuditExportIdentity {
            source: AuditSourceId::new(source).unwrap(),
            destination: AuditDestinationId::new("reporting").unwrap(),
        },
        actor: ActorId::new("synthetic-operator").unwrap(),
        reason: ErrorCode::new("enable-reporting").unwrap(),
    }
}
async fn state(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('state',(SELECT to_jsonb(s) FROM scheduler_audit_reporting_state s),'deliveries',(SELECT jsonb_agg(d ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries d),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a))::text")
        .fetch_one(&f.pool).await
}
async fn historical(f: &PostgresFixture, count: i64) -> Result<Vec<i64>, sqlx::Error> {
    // Model the migration-frozen prefix; actual upgrade/barrier is verified by
    // audit_reporting_schema_postgres. New audits below remain trigger-captured.
    let ids = sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action) SELECT 'global','synthetic-history','historical-event' FROM generate_series(1,$1::bigint) RETURNING audit_id")
        .bind(count).fetch_all(&f.pool).await?;
    sqlx::query("DELETE FROM scheduler_audit_reporting_deliveries")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_audit_reporting_state SET backfill_through_audit_id=(SELECT COALESCE(max(audit_id),0) FROM scheduler_audit),backfill_after_audit_id=0,backfill_complete=$1")
        .bind(count == 0).execute(&f.pool).await?;
    Ok(ids)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn create_only_binding_is_audited_once_and_rejects_independent_identity_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let repo = PostgresAuditReportingRepository::new(f.pool.clone());
    let cmd = command("source");
    let limit = AuditBackfillLimit::new(1)?;
    assert_eq!(
        repo.backfill(&cmd.identity, limit).await,
        Err(AuditExportError::NotConfigured)
    );
    let (one, two) = tokio::join!(repo.configure(&cmd), repo.configure(&cmd));
    let outcomes = [one?, two?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|&&v| v == AuditReportingOutcome::Configured)
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|&&v| v == AuditReportingOutcome::AlreadyConfigured)
            .count(),
        1
    );
    let saved = state(&f).await?;
    for conflict in [
        command("other-source"),
        AuditReportingCommand {
            identity: AuditExportIdentity {
                destination: AuditDestinationId::new("other-destination")?,
                ..cmd.identity.clone()
            },
            ..cmd.clone()
        },
    ] {
        assert_eq!(
            repo.configure(&conflict).await?,
            AuditReportingOutcome::IdentityConflict
        );
        assert_eq!(
            repo.backfill(&conflict.identity, limit).await,
            Err(AuditExportError::IdentityMismatch)
        );
        assert_eq!(state(&f).await?, saved);
    }
    let audit:(String,String,String,String,String)=sqlx::query_as("SELECT actor,reason,scope,reporting_source_id,reporting_destination_id FROM scheduler_audit WHERE action='audit-reporting-configured'").fetch_one(&f.pool).await?;
    assert_eq!(
        audit,
        (
            "synthetic-operator".into(),
            "enable-reporting".into(),
            "global".into(),
            "source".into(),
            "reporting".into()
        )
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries")
            .fetch_one(&f.pool)
            .await?,
        1
    );
    let empty = repo.backfill(&cmd.identity, limit).await?;
    assert!(empty.complete);
    assert_eq!(
        (empty.examined, empty.enqueued, empty.through),
        (0, 0, None)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn bounded_backfill_uses_lookahead_preserves_receipts_and_stops_at_frozen_boundary()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let ids = historical(&f, 5).await?;
    let repo = PostgresAuditReportingRepository::new(f.pool.clone());
    let cmd = command("source");
    repo.configure(&cmd).await?;
    // Already captured/acknowledged historical row must never be reset by backfill.
    sqlx::query("INSERT INTO scheduler_audit_reporting_deliveries(audit_id,generation,published_at) VALUES($1,7,clock_timestamp())").bind(ids[0]).execute(&f.pool).await?;
    let scheduling_before = support::transaction_retry::snapshot(&f).await?;
    let limit = AuditBackfillLimit::new(2)?;
    let first = repo.backfill(&cmd.identity, limit).await?;
    assert_eq!(
        (
            first.examined,
            first.enqueued,
            first.after.unwrap().get(),
            first.complete
        ),
        (2, 1, ids[1] as u64, false)
    );
    let (second, third) = tokio::join!(
        repo.backfill(&cmd.identity, limit),
        repo.backfill(&cmd.identity, limit)
    );
    let reports = [second?, third?];
    assert_eq!(
        reports.iter().map(|r| u32::from(r.examined)).sum::<u32>(),
        3
    );
    assert_eq!(reports.iter().filter(|r| r.complete).count(), 1);
    assert!(
        reports
            .iter()
            .all(|r| r.through.unwrap().get() == ids[4] as u64)
    );
    let saved = state(&f).await?;
    assert_eq!(
        support::transaction_retry::snapshot(&f).await?,
        scheduling_before
    );
    let last = repo.backfill(&cmd.identity, limit).await?;
    assert_eq!(
        (
            last.examined,
            last.enqueued,
            last.after.unwrap().get(),
            last.complete
        ),
        (0, 0, ids[4] as u64, true)
    );
    assert_eq!(state(&f).await?, saved);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries")
            .fetch_one(&f.pool)
            .await?,
        6
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT generation FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1 AND published_at IS NOT NULL").bind(ids[0]).fetch_one(&f.pool).await?,7);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_failure_rolls_back_binding_and_only_known_aborts_retry()
-> Result<(), Box<dyn std::error::Error>> {
    for (sqlstate, attempts, expected_calls, expected_samples, success) in [
        ("40001", 2, 2, 1, true),
        ("40P01", 2, 2, 1, true),
        ("23505", 2, 1, 0, false),
        ("40001", 1, 1, 0, false),
    ] {
        let f = PostgresFixture::start().await?;
        migrate_postgres(&f.pool).await?;
        inject(&f, "audit", sqlstate, 1).await?;
        let before = state(&f).await?;
        let samples = Arc::new(Samples::default());
        let repo = if attempts == 1 {
            PostgresAuditReportingRepository::new(f.pool.clone())
        } else {
            PostgresAuditReportingRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), attempts, Duration::from_millis(1)),
            )
        };
        let result = repo.configure(&command("source")).await;
        if success {
            assert_eq!(result?, AuditReportingOutcome::Configured);
        } else {
            assert_eq!(result, Err(AuditExportError::Unavailable));
            assert_eq!(state(&f).await?, before);
        }
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn backfill_failure_rolls_back_insert_and_checkpoint_then_retries_whole_pass()
-> Result<(), Box<dyn std::error::Error>> {
    for (sqlstate, retry) in [
        ("40001", true),
        ("40P01", true),
        ("23505", true),
        ("40001", false),
    ] {
        let f = PostgresFixture::start().await?;
        migrate_postgres(&f.pool).await?;
        historical(&f, 3).await?;
        let cmd = command("source");
        PostgresAuditReportingRepository::new(f.pool.clone())
            .configure(&cmd)
            .await?;
        // Fail checkpoint update after ledger insertion. A sequence survives
        // rollback and ensures only the first transaction attempt is aborted.
        sqlx::raw_sql(&format!("CREATE SEQUENCE backfill_fault_calls; CREATE FUNCTION backfill_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('backfill_fault_calls')=1 THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE='{sqlstate}'; END IF; RETURN NEW; END $$; CREATE TRIGGER backfill_fault BEFORE UPDATE ON scheduler_audit_reporting_state FOR EACH ROW EXECUTE FUNCTION backfill_fault()"))
            .execute(&f.pool).await?;
        let saved = state(&f).await?;
        let samples = Arc::new(Samples::default());
        let repo = if retry {
            PostgresAuditReportingRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(1)),
            )
        } else {
            PostgresAuditReportingRepository::new(f.pool.clone())
        };
        let result = repo
            .backfill(&cmd.identity, AuditBackfillLimit::new(2)?)
            .await;
        if retry && sqlstate != "23505" {
            let report = result?;
            assert_eq!(
                (report.examined, report.enqueued, report.complete),
                (2, 2, false)
            );
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(result, Err(AuditExportError::Unavailable));
            assert_eq!(state(&f).await?, saved);
            assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
        }
    }
    Ok(())
}
