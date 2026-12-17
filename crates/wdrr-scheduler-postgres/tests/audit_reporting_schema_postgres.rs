mod support {
    pub mod migrations;
    pub mod postgres;
}
use support::postgres::PostgresFixture;
use wdrr_scheduler_postgres::migrate_postgres;
const VERSION: i64 = 20261207163821;
const DDL: &str = include_str!("../migrations/20261207163821_record_audit_reporting_delivery.sql");
async fn before(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::migrate::Migrator::new(support::migrations::Before(VERSION))
        .await?
        .run(&f.pool)
        .await?;
    Ok(())
}
async fn audit<'a, E>(executor: E, label: &str) -> Result<i64, sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    sqlx::query_scalar("INSERT INTO scheduler_audit (scope,actor,action) VALUES('global',$1,'synthetic-audit') RETURNING audit_id").bind(label).fetch_one(executor).await
}
async fn replay(f: &PostgresFixture) -> Result<(), sqlx::Error> {
    let mut tx = f.pool.begin().await?;
    sqlx::raw_sql(DDL).execute(&mut *tx).await?;
    tx.commit().await
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn upgrade_freezes_old_prefix_without_bulk_backfill_and_replay_preserves_receipts()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    before(&f).await?;
    let first = audit(&f.pool, "old-first").await?;
    let second = audit(&f.pool, "old-second").await?;
    migrate_postgres(&f.pool).await?;
    let state:(i64,i64,bool,Option<String>,Option<String>)=sqlx::query_as("SELECT backfill_through_audit_id,backfill_after_audit_id,backfill_complete,source_id,destination_id FROM scheduler_audit_reporting_state").fetch_one(&f.pool).await?;
    assert_eq!(state, (second, 0, false, None, None));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries")
            .fetch_one(&f.pool)
            .await?,
        0
    );
    let current = audit(&f.pool, "new").await?;
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries"
        )
        .fetch_one(&f.pool)
        .await?,
        [current]
    );
    // Simulate one committed bounded backfill and one acknowledged delivery.
    sqlx::query("INSERT INTO scheduler_audit_reporting_deliveries(audit_id) VALUES($1)")
        .bind(first)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_audit_reporting_state SET backfill_after_audit_id=$1,source_id='source',destination_id='reporting'").bind(first).execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET generation=1,published_at=clock_timestamp() WHERE audit_id=$1").bind(current).execute(&f.pool).await?;
    let before: Vec<String> = sqlx::query_scalar(
        "SELECT to_jsonb(d)::text FROM scheduler_audit_reporting_deliveries d ORDER BY audit_id",
    )
    .fetch_all(&f.pool)
    .await?;
    replay(&f).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261216173000_index_audit_delivery_eligibility.sql"
    ))
    .execute(&f.pool)
    .await?;
    let index: String = sqlx::query_scalar(
        "SELECT pg_get_indexdef('scheduler_audit_reporting_eligible'::regclass)",
    )
    .fetch_one(&f.pool)
    .await?;
    assert!(index.contains("COALESCE(lease_expires_at, enqueued_at), audit_id"));
    assert!(index.contains("published_at IS NULL") && index.contains("generation <"));
    migrate_postgres(&f.pool).await?;
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit"
        )
        .fetch_one(&f.pool)
        .await?,
        [first, second, current]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT backfill_through_audit_id FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?,
        second
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT backfill_after_audit_id FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?,
        first
    );
    assert_eq!(
        sqlx::query_scalar::<_, Vec<String>>(
            "SELECT array_agg(source_id||':'||destination_id) FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?,
        ["source:reporting"]
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT to_jsonb(d)::text FROM scheduler_audit_reporting_deliveries d ORDER BY audit_id"
        )
        .fetch_all(&f.pool)
        .await?,
        before
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn capture_is_atomic_survives_reverse_commit_order_and_rolls_back_with_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT backfill_complete FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?
    );
    let mut earlier = f.pool.begin().await?;
    let low = audit(&mut *earlier, "late-commit").await?;
    let high = audit(&f.pool, "early-commit").await?;
    assert!(low < high);
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries"
        )
        .fetch_one(&f.pool)
        .await?,
        [high]
    );
    earlier.commit().await?;
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries"
        )
        .fetch_one(&f.pool)
        .await?,
        [low, high]
    );
    let mut aborted = f.pool.begin().await?;
    let rolled = audit(&mut *aborted, "aborted").await?;
    aborted.rollback().await?;
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1)"
        )
        .bind(rolled)
        .fetch_one(&f.pool)
        .await?
    );
    // Capture failure cannot commit its parent audit.
    sqlx::raw_sql("CREATE FUNCTION reject_audit_reporting() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic capture failure'; END $$; CREATE TRIGGER reject_audit_reporting BEFORE INSERT ON scheduler_audit_reporting_deliveries FOR EACH ROW EXECUTE FUNCTION reject_audit_reporting()").execute(&f.pool).await?;
    assert!(audit(&f.pool, "capture-failed").await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scheduler_audit WHERE actor='capture-failed'"
        )
        .fetch_one(&f.pool)
        .await?,
        0
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn migration_barrier_waits_for_old_audit_writer_before_freezing_history()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    before(&f).await?;
    let mut writer = f.pool.begin().await?;
    let old = audit(&mut *writer, "old-in-flight").await?;
    let pool = f.pool.clone();
    let migration = tokio::spawn(async move { migrate_postgres(&pool).await });
    // Verify the migration is blocked on the actual audit lock, not a sleep guess.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks \
             WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database()) \
             AND relation='scheduler_audit'::regclass AND mode='ShareRowExclusiveLock' AND NOT granted)",
        )
        .fetch_one(&f.pool)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    assert!(!migration.is_finished());
    writer.commit().await?;
    migration.await??;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT backfill_through_audit_id FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?,
        old
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries")
            .fetch_one(&f.pool)
            .await?,
        0
    );
    let new = audit(&f.pool, "after-migration").await?;
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries"
        )
        .fetch_one(&f.pool)
        .await?,
        [new]
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn schema_constraints_and_invoker_trigger_shape_are_enforced_without_policy_defaults()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    migrate_postgres(&f.pool).await?;
    let id = audit(&f.pool, "operator").await?;
    for statement in [
        "UPDATE scheduler_audit_reporting_deliveries SET generation=-1",
        "UPDATE scheduler_audit_reporting_deliveries SET lease_expires_at=clock_timestamp()",
        "UPDATE scheduler_audit_reporting_deliveries SET published_at=clock_timestamp()",
        "UPDATE scheduler_audit_reporting_deliveries SET generation=1,lease_expires_at='infinity'",
        "UPDATE scheduler_audit_reporting_state SET source_id='source'",
        "UPDATE scheduler_audit_reporting_state SET backfill_after_audit_id=1",
        "INSERT INTO scheduler_audit_reporting_state(singleton,backfill_through_audit_id,backfill_complete) VALUES(false,0,true)",
    ] {
        assert!(
            sqlx::query(statement).execute(&f.pool).await.is_err(),
            "{statement}"
        );
    }
    assert!(
        sqlx::query("DELETE FROM scheduler_audit WHERE audit_id=$1")
            .bind(id)
            .execute(&f.pool)
            .await
            .is_err()
    );
    let trigger:String=sqlx::query_scalar("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid='scheduler_audit'::regclass AND tgname='scheduler_audit_capture_reporting'").fetch_one(&f.pool).await?;
    assert!(trigger.contains("AFTER INSERT"));
    let definer:bool=sqlx::query_scalar("SELECT prosecdef FROM pg_proc WHERE oid='scheduler_capture_audit_reporting()'::regprocedure").fetch_one(&f.pool).await?;
    assert!(!definer);
    let valid:bool=sqlx::query_scalar("SELECT convalidated FROM pg_constraint WHERE conrelid='scheduler_audit'::regclass AND conname='scheduler_audit_reporting_configuration_check'").fetch_one(&f.pool).await?;
    assert!(!valid);
    assert!(sqlx::query("INSERT INTO scheduler_audit(scope,actor,action,reason) VALUES('global','operator','audit-reporting-configured','setup')").execute(&f.pool).await.is_err());
    sqlx::query("INSERT INTO scheduler_audit(scope,actor,action,reason,reporting_source_id,reporting_destination_id) VALUES('global','operator','audit-reporting-configured','setup','source','reporting')").execute(&f.pool).await?;
    assert!(sqlx::query("INSERT INTO scheduler_audit(scope,actor,action,reporting_source_id,reporting_destination_id) VALUES('global','operator','synthetic-audit','source','reporting')").execute(&f.pool).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn transaction_with_older_repeatable_read_snapshot_still_captures_a_later_insert()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    before(&f).await?;
    let old = audit(&f.pool, "old").await?;
    let mut writer = f.pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *writer)
        .await?;
    // Establish the old data snapshot without holding an audit-table read lock
    // that would itself prevent ALTER TABLE from completing.
    sqlx::query("SELECT * FROM scheduler_capacity")
        .fetch_all(&mut *writer)
        .await?;
    migrate_postgres(&f.pool).await?;
    let new = audit(&mut *writer, "new-under-old-snapshot").await?;
    writer.commit().await?;
    assert!(new > old);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT backfill_through_audit_id FROM scheduler_audit_reporting_state"
        )
        .fetch_one(&f.pool)
        .await?,
        old
    );
    assert_eq!(
        sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT array_agg(audit_id ORDER BY audit_id) FROM scheduler_audit_reporting_deliveries"
        )
        .fetch_one(&f.pool)
        .await?,
        [new]
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or a CREATEROLE-capable dedicated WDRR_TEST_DATABASE_URL"]
async fn invoker_capture_requires_explicit_writer_grants_and_does_not_grant_receipt_updates()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let role = format!("wdrr_audit_report_test_{}", std::process::id());
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&f.pool)
        .await?;
    let schema = format!("\"{}\"", schema.replace('"', "\"\""));
    sqlx::query(&format!("CREATE ROLE {role} NOLOGIN"))
        .execute(&f.pool)
        .await?;
    sqlx::query(&format!("GRANT USAGE ON SCHEMA {schema} TO {role}"))
        .execute(&f.pool)
        .await?;
    sqlx::query(&format!("GRANT INSERT ON scheduler_audit TO {role}"))
        .execute(&f.pool)
        .await?;
    sqlx::query(&format!(
        "GRANT USAGE ON SEQUENCE scheduler_audit_audit_id_seq TO {role}"
    ))
    .execute(&f.pool)
    .await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL ROLE {role}"))
        .execute(&mut *tx)
        .await?;
    let error=sqlx::query("INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','restricted','synthetic-audit')").execute(&mut *tx).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    assert!(
        error
            .as_database_error()
            .unwrap()
            .message()
            .contains("scheduler_audit_reporting_deliveries")
    );
    tx.rollback().await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scheduler_audit WHERE actor='restricted'"
        )
        .fetch_one(&f.pool)
        .await?,
        0
    );
    sqlx::query(&format!(
        "GRANT INSERT ON scheduler_audit_reporting_deliveries TO {role}"
    ))
    .execute(&f.pool)
    .await?;
    sqlx::query(&format!(
        "GRANT SELECT(audit_id) ON scheduler_audit_reporting_deliveries TO {role}"
    ))
    .execute(&f.pool)
    .await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL ROLE {role}"))
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','restricted','synthetic-audit')").execute(&mut *tx).await?;
    tx.commit().await?;
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries d JOIN scheduler_audit a USING(audit_id) WHERE a.actor='restricted'").fetch_one(&f.pool).await?,1);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT has_table_privilege($1,'scheduler_audit_reporting_deliveries','UPDATE')"
        )
        .bind(&role)
        .fetch_one(&f.pool)
        .await?
    );
    sqlx::query(&format!("DROP OWNED BY {role}"))
        .execute(&f.pool)
        .await?;
    sqlx::query(&format!("DROP ROLE {role}"))
        .execute(&f.pool)
        .await?;
    Ok(())
}

const VERIFY_ENQUEUE: &str =
    include_str!("../migrations/20261217133839_verify_audit_delivery_enqueue_time.sql");

async fn assert_enqueue_refused(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let err = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(err.to_string().contains("enqueued_at"), "{err}");
    let direct = sqlx::raw_sql(VERIFY_ENQUEUE)
        .execute(&f.pool)
        .await
        .unwrap_err();
    assert_eq!(
        direct.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23514")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn incompatible_enqueue_column_blocks_upgrade_before_history_or_receipts_change()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    sqlx::migrate::Migrator::new(support::migrations::Before(20261216173000))
        .await?
        .run(&f.pool)
        .await?;
    sqlx::query(
        "ALTER TABLE scheduler_audit_reporting_deliveries ADD COLUMN enqueued_at timestamptz",
    )
    .execute(&f.pool)
    .await?;
    let id = audit(&f.pool, "waiting").await?;
    assert_enqueue_refused(&f).await?;
    sqlx::query("ALTER TABLE scheduler_audit_reporting_deliveries ALTER COLUMN enqueued_at SET DEFAULT statement_timestamp()")
        .execute(&f.pool).await?;
    assert_enqueue_refused(&f).await?;
    let untouched: (i64, bool, i64, bool) = sqlx::query_as(
        "SELECT audit_id, enqueued_at IS NULL, generation,
            NOT EXISTS (SELECT FROM _sqlx_migrations WHERE version >= 20261216173000)
         FROM scheduler_audit_reporting_deliveries",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(untouched, (id, true, 0, true));

    // Simulate a reviewed repair of just the missing timestamp.
    sqlx::raw_sql(
        "UPDATE scheduler_audit_reporting_deliveries SET enqueued_at=statement_timestamp()
         WHERE enqueued_at IS NULL;
         ALTER TABLE scheduler_audit_reporting_deliveries ALTER COLUMN enqueued_at SET NOT NULL;",
    )
    .execute(&f.pool)
    .await?;
    migrate_postgres(&f.pool).await?;
    let new = audit(&f.pool, "captured").await?;
    use wdrr_scheduler_core::{
        ActorId, AuditDestinationId, AuditExportIdentity, AuditExportLease, AuditExportRepository,
        AuditRecordLimit, AuditReportingCommand, AuditReportingRepository, AuditSourceId,
        ErrorCode,
    };
    let repo = wdrr_scheduler_postgres::PostgresAuditReportingRepository::new(f.pool.clone());
    let command = AuditReportingCommand {
        identity: AuditExportIdentity {
            source: AuditSourceId::new("source")?,
            destination: AuditDestinationId::new("reporting")?,
        },
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("enable")?,
    };
    repo.configure(&command).await?;
    for expected in [id, new] {
        let delivery = repo
            .claim(
                &command.identity,
                AuditExportLease::new(std::time::Duration::from_secs(60))?,
                AuditRecordLimit::new(AuditRecordLimit::MAX_BYTES)?,
            )
            .await?
            .expect("both repaired and newly captured deliveries are claimable");
        assert_eq!(delivery.receipt.audit_id.get(), expected as u64);
        assert_eq!(delivery.receipt.generation.get(), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn audit_enqueue_definition_is_checked_after_sqlx_has_recorded_the_migration()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    for change in [
        "DROP DEFAULT",
        "SET DEFAULT 'infinity'",
        "SET DEFAULT CURRENT_TIMESTAMP",
        "SET DEFAULT statement_timestamp(), ALTER COLUMN enqueued_at DROP NOT NULL",
    ] {
        sqlx::query(&format!(
            "ALTER TABLE scheduler_audit_reporting_deliveries ALTER COLUMN enqueued_at {change}"
        ))
        .execute(&f.pool)
        .await?;
        assert_enqueue_refused(&f).await?;
    }
    sqlx::query("ALTER TABLE scheduler_audit_reporting_deliveries DROP COLUMN enqueued_at")
        .execute(&f.pool)
        .await?;
    assert_enqueue_refused(&f).await?;
    for kind in ["timestamp", "timestamptz(0)", "date"] {
        sqlx::query(&format!(
            "ALTER TABLE scheduler_audit_reporting_deliveries ADD COLUMN enqueued_at {kind}
             NOT NULL DEFAULT statement_timestamp()",
        ))
        .execute(&f.pool)
        .await?;
        assert_enqueue_refused(&f).await?;
        sqlx::query("ALTER TABLE scheduler_audit_reporting_deliveries DROP COLUMN enqueued_at")
            .execute(&f.pool)
            .await?;
    }
    sqlx::raw_sql(include_str!(
        "../migrations/20261216173000_index_audit_delivery_eligibility.sql"
    ))
    .execute(&f.pool)
    .await?;
    sqlx::raw_sql(VERIFY_ENQUEUE).execute(&f.pool).await?;
    sqlx::query("ALTER TABLE scheduler_audit_reporting_deliveries ALTER COLUMN enqueued_at TYPE timestamptz(6)")
        .execute(&f.pool).await?;
    sqlx::raw_sql(VERIFY_ENQUEUE).execute(&f.pool).await?;
    // DROP COLUMN also removed the recorded timestamp range check.
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(error.to_string().contains("timestamp_range"), "{error}");
    sqlx::raw_sql(include_str!(
        "../migrations/20261217193010_bound_decoded_timestamps.sql"
    ))
    .execute(&f.pool)
    .await?;
    migrate_postgres(&f.pool).await?;
    Ok(())
}
