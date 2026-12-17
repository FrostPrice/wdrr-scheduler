mod support {
    pub mod migrations;
    pub mod postgres;
    pub mod queue_drift;
}

use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn migration_creates_bounded_durable_state() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;

    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() \
         AND table_name IN ('scheduler_capacity', 'scheduler_partitions', \
         'scheduler_user_queues', 'scheduler_user_rates', 'scheduler_jobs', \
         'scheduler_outbox', 'scheduler_audit')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(tables, 7);

    assert!(
        sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (0)")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (2)")
        .execute(&fixture.pool)
        .await?;

    let boundary: (String,String)=sqlx::query_as("SELECT data_type,is_nullable FROM information_schema.columns \
        WHERE table_schema=current_schema() AND table_name='scheduler_partitions' AND column_name='ring_turn_end'").fetch_one(&fixture.pool).await?;
    assert_eq!(boundary, ("bigint".into(), "YES".into()));

    sqlx::raw_sql(include_str!(
        "../migrations/20261215212500_index_outbox_delivery_eligibility.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    let index: String =
        sqlx::query_scalar("SELECT pg_get_indexdef('scheduler_outbox_eligibility'::regclass)")
            .fetch_one(&fixture.pool)
            .await?;
    assert!(index.contains("COALESCE(claim_expires_at, created_at), delivery_id"));
    assert!(index.contains("published_at IS NULL") && index.contains("claim_generation <"));

    // Replaying the forward claim migration must preserve an existing
    // pending job, not only an empty catalog.
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1000, 1, 1, 1, 1, \
         16, 2, 2, 1000, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    for (cursor, end) in [(Some(1_i64), None), (None, Some(2_i64)), (Some(2), Some(1))] {
        let error = sqlx::query("UPDATE scheduler_partitions SET ring_cursor=$1, ring_turn_end=$2")
            .bind(cursor)
            .bind(end)
            .execute(&fixture.pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.constraint()),
            Some("scheduler_partitions_ring_bounds")
        );
    }
    sqlx::query("UPDATE scheduler_partitions SET ring_cursor=2, ring_turn_end=3, ring_turn=4")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'user', 2, 1, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, \
         payload_bytes, expires_at) VALUES ('job', 'sample', 'tenant', 'provider', 'user', \
         1, 'synthetic', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;

    sqlx::query(
        "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, \
         event_type, payload_version, body) VALUES ('delivery', 'job', 1, 'job.succeeded', 1, $1)",
    )
    .bind(vec![1_u8, 2, 3])
    .execute(&fixture.pool)
    .await?;

    sqlx::raw_sql(include_str!(
        "../migrations/202609250001_create_scheduler_schema.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    let saved: (i64, i64, i64) =
        sqlx::query_as("SELECT ring_cursor, ring_turn_end, ring_turn FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(saved, (2, 3, 4));
    sqlx::query("UPDATE scheduler_partitions SET ring_cursor=NULL, ring_turn_end=NULL")
        .execute(&fixture.pool)
        .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260929104010_scope_ring_position_uniqueness.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260929112000_record_claim_handoff.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260929142700_record_attempt_start.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260930111529_index_unstarted_handoff_expiry.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260930114240_record_max_lease_deadline.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260930134517_lease_outbox_publication.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261007000001_record_head_repair_audit.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261013182744_record_counter_repair_audit.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;

    let repair_columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'scheduler_audit' \
         AND column_name IN ('previous_head_sequence', 'corrected_head_sequence') \
         AND data_type = 'bigint'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(repair_columns, 2);
    let counter_repair_columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() \
         AND table_name = 'scheduler_audit' AND data_type = 'bigint' AND column_name IN \
         ('previous_pending_count', 'corrected_pending_count', 'previous_in_flight', \
         'corrected_in_flight', 'previous_unstarted', 'corrected_unstarted')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counter_repair_columns, 6);
    let counter_repair_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass \
         AND conname = 'scheduler_audit_counter_repair_values_check' \
         AND pg_get_constraintdef(oid) LIKE '%partition-counters-repaired%' \
         AND pg_get_constraintdef(oid) LIKE '%global-capacity-repaired%'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counter_repair_constraint, 1);
    assert!(
        sqlx::query(
            "INSERT INTO scheduler_audit (scope, actor, action, reason) \
             VALUES ('global', 'operator', 'global-capacity-repaired', 'counter-drift')",
        )
        .execute(&fixture.pool)
        .await
        .is_err()
    );
    let repair_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass \
         AND conname = 'scheduler_audit_head_repair_values_check' \
         AND pg_get_constraintdef(oid) LIKE '%previous_head_sequence%' \
         AND pg_get_constraintdef(oid) LIKE '%corrected_head_sequence%'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(repair_constraint, 1);
    assert!(
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action) \
         VALUES ('sample', 'tenant', 'provider', 'operator', 'queue-head-repaired')",
        )
        .execute(&fixture.pool)
        .await
        .is_err()
    );

    let outbox_columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'scheduler_outbox' \
         AND column_name IN ('claim_generation', 'claim_expires_at')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(outbox_columns, 2);
    let claim_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint WHERE conrelid = 'scheduler_outbox'::regclass \
         AND pg_get_constraintdef(oid) LIKE '%claim_generation >= 0%'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(claim_constraint, 1);
    let preserved_outbox: (i64, Option<chrono::DateTime<chrono::Utc>>, Vec<u8>) = sqlx::query_as(
        "SELECT claim_generation, claim_expires_at, body FROM scheduler_outbox \
         WHERE delivery_id = 'delivery'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(preserved_outbox, (0, None, vec![1, 2, 3]));

    let capacity: (i64, i64) = sqlx::query_as(
        "SELECT pending_count, max_pending FROM scheduler_capacity WHERE singleton = true",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(capacity, (0, 2));
    let preserved_job: (
        String,
        Option<String>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "SELECT state, lease_owner, claimed_at FROM scheduler_jobs WHERE job_id = 'job'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(preserved_job, ("pending".to_owned(), None, None));
    let marker: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT attempt_started_at FROM scheduler_jobs WHERE job_id = 'job'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(marker, None);
    let max_lease: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT max_lease_expires_at FROM scheduler_jobs WHERE job_id = 'job'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(max_lease, None);
    let marker_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint WHERE conrelid = 'scheduler_jobs'::regclass \
         AND conname = 'scheduler_jobs_attempt_start_check'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(marker_constraint, 1);
    let max_lease_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint WHERE conrelid = 'scheduler_jobs'::regclass \
         AND conname = 'scheduler_jobs_max_lease_deadline_check'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(max_lease_constraint, 1);
    assert!(
        sqlx::query(
            "UPDATE scheduler_jobs SET attempt_started_at = clock_timestamp() WHERE job_id = 'job'"
        )
        .execute(&fixture.pool)
        .await
        .is_err()
    );

    let indexes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() \
         AND indexname IN ('scheduler_active_ring', 'scheduler_jobs_active_fifo', \
         'scheduler_jobs_expiry', 'scheduler_jobs_lease_expiry', \
         'scheduler_outbox_backlog', 'scheduler_audit_partition', \
         'scheduler_jobs_unstarted_handoff_expiry')",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(indexes, 7);
    let handoff_index: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() \
         AND indexname = 'scheduler_jobs_unstarted_handoff_expiry'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(handoff_index.contains("(handoff_expires_at, job_id)"));
    assert!(handoff_index.contains("attempt_started_at IS NULL"));
    let ring_index: (bool, String) = sqlx::query_as(
        "SELECT i.indisunique, pg_get_indexdef(i.indexrelid) \
         FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.relname = 'scheduler_queue_ring_position'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(ring_index.0);
    assert!(
        ring_index
            .1
            .contains("(namespace, tenant, provider, ring_position)")
    );
    let global_ring_constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint \
         WHERE conname = 'scheduler_user_queues_ring_position_key'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(global_ring_constraint, 0);

    let lease_index: (bool, String) = sqlx::query_as(
        "SELECT i.indisunique, pg_get_indexdef(i.indexrelid) \
         FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.relname = 'scheduler_jobs_unique_lease_token'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert!(lease_index.0);
    assert!(lease_index.1.contains("WHERE (lease_token IS NOT NULL)"));

    sqlx::raw_sql(include_str!(
        "../migrations/20261216182700_enforce_one_lease_per_fifo.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    let fifo_index: String =
        sqlx::query_scalar("SELECT pg_get_indexdef('scheduler_jobs_one_lease_per_fifo'::regclass)")
            .fetch_one(&fixture.pool)
            .await?;
    assert!(fifo_index.starts_with("CREATE UNIQUE INDEX"));
    assert!(fifo_index.contains("(namespace, tenant, provider, effective_user)"));
    assert!(fifo_index.ends_with("WHERE (state = 'leased'::text)"));

    assert!(
        sqlx::query("UPDATE scheduler_capacity SET pending_count = 3")
            .execute(&fixture.pool)
            .await
            .is_err()
    );
    sqlx::raw_sql(include_str!(
        "../migrations/20261111000100_index_partition_due_jobs.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let due_index: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = 'scheduler_jobs_partition_due'"
    ).fetch_one(&fixture.pool).await?;
    assert!(due_index.contains("(namespace, tenant, provider, expires_at, job_id)"));
    assert!(due_index.contains("pending"));
    assert!(due_index.contains("retry_wait"));
    assert!(!due_index.contains("leased"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn policy_control_audit_schema_replays_and_requires_changed_values()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action) VALUES ('sample', 'tenant', 'provider', 'operator', 'existing-action')").execute(&fixture.pool).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261111000200_record_policy_control_audit.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    let definition: String = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'scheduler_audit_policy_control_values_check'").fetch_one(&fixture.pool).await?;
    assert!(definition.contains("queue-weight-changed"));
    assert!(definition.contains("partition-pause-changed"));
    for action in ["partition-pause-changed", "queue-weight-changed"] {
        assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason) VALUES ('sample', 'tenant', 'provider', 'operator', $1, 'maintenance')").bind(action).execute(&fixture.pool).await.is_err());
    }
    sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_partition_mode, corrected_partition_mode) VALUES ('sample', 'tenant', 'provider', 'operator', 'partition-pause-changed', 'maintenance', 'active', 'paused')").execute(&fixture.pool).await?;
    assert!(sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, actor, action, reason, previous_queue_weight, corrected_queue_weight) VALUES ('sample', 'tenant', 'provider', 'user', 'operator', 'queue-weight-changed', 'maintenance', 1, 1)").execute(&fixture.pool).await.is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(count, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn duplicate_fifo_leases_require_a_fenced_drain_before_the_unique_index()
-> Result<(), Box<dyn std::error::Error>> {
    use std::{num::NonZeroU16, time::Duration};
    use wdrr_scheduler_core::{
        HandoffRecoveryRepository, RetryPolicy, StartedLeaseRecoveryRepository,
    };
    use wdrr_scheduler_postgres::{
        PostgresHandoffRecoveryRepository, PostgresStartedLeaseRecoveryRepository, migrate_postgres,
    };
    let f = PostgresFixture::start().await?;
    sqlx::migrate::Migrator::new(support::migrations::Before(20261216182700))
        .await?
        .run(&f.pool)
        .await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_user_queues SET head_sequence=1,deficit=0,visit_funded=false;
         UPDATE scheduler_partitions SET in_flight=2,unstarted=1;
         UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='token-' || user_sequence,
           claimed_at=clock_timestamp()-interval '3 minutes',
           handoff_expires_at=clock_timestamp()-interval '2 minutes',
           lease_expires_at=clock_timestamp()-interval '1 minute',
           previous_attempts=CASE WHEN user_sequence=1 THEN 1 ELSE 0 END,
           attempt_started_at=CASE WHEN user_sequence=1 THEN clock_timestamp()-interval '2 minutes' END;",
    ).execute(&f.pool).await?;
    // A name collision must not bypass duplicate detection. A failed
    // concurrent unique build leaves a real invalid index in the catalog.
    sqlx::query(
        "CREATE INDEX scheduler_jobs_one_lease_per_fifo
         ON scheduler_jobs(namespace,tenant,provider,effective_user) WHERE state='leased'",
    )
    .execute(&f.pool)
    .await?;
    assert_fifo_index_refused(&f).await?;
    sqlx::query("DROP INDEX scheduler_jobs_one_lease_per_fifo")
        .execute(&f.pool)
        .await?;
    let failed = sqlx::query(
        "CREATE UNIQUE INDEX CONCURRENTLY scheduler_jobs_one_lease_per_fifo
         ON scheduler_jobs(namespace,tenant,provider,effective_user) WHERE state='leased'",
    )
    .execute(&f.pool)
    .await
    .unwrap_err();
    assert!(
        failed
            .as_database_error()
            .is_some_and(|e| e.is_unique_violation())
    );
    assert!(!sqlx::query_scalar::<_,bool>(
        "SELECT indisvalid FROM pg_index WHERE indexrelid='scheduler_jobs_one_lease_per_fifo'::regclass",
    ).fetch_one(&f.pool).await?);
    assert_fifo_index_refused(&f).await?;
    sqlx::query("DROP INDEX scheduler_jobs_one_lease_per_fifo")
        .execute(&f.pool)
        .await?;
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(
        error.to_string().contains("duplicate FIFO leases"),
        "{error}"
    );
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM _sqlx_migrations WHERE version >= 20261216182700)",
        )
        .fetch_one(&f.pool)
        .await?
    );
    let before: (Vec<String>,i32,i32,bool)=sqlx::query_as(
        "SELECT ARRAY(SELECT lease_token FROM scheduler_jobs ORDER BY user_sequence),in_flight,unstarted,
         to_regclass('scheduler_jobs_one_lease_per_fifo') IS NULL FROM scheduler_partitions",
    ).fetch_one(&f.pool).await?;
    assert_eq!(
        before,
        (vec!["token-1".into(), "token-2".into()], 2, 1, true)
    );
    // Install the additive handoff marker before using the new reapers on
    // a schema that cannot yet accept the unique lease index.
    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    let marked: Vec<bool> =
        sqlx::query_scalar("SELECT handoff_displaced FROM scheduler_jobs ORDER BY user_sequence")
            .fetch_all(&f.pool)
            .await?;
    assert_eq!(marked, [false, true]);
    let handoffs = PostgresHandoffRecoveryRepository::new(f.pool.clone())
        .recover_expired(NonZeroU16::MIN)
        .await?;
    assert_eq!(handoffs.recovered[0].job_id.as_str(), "job-2");
    assert_eq!(handoffs.recovered[0].truncated_credit, 1);
    let started = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
        .recover_expired(
            NonZeroU16::MIN,
            RetryPolicy::new(2)?,
            Duration::from_secs(30),
        )
        .await?;
    assert_eq!(started.retried.len(), 1);
    migrate_postgres(&f.pool).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261216182700_enforce_one_lease_per_fifo.sql"
    ))
    .execute(&f.pool)
    .await?;
    migrate_postgres(&f.pool).await?;
    let after:(Vec<String>,i32,i32,i64,i64,i64)=sqlx::query_as(
        "SELECT ARRAY(SELECT state FROM scheduler_jobs WHERE lease_token IS NULL ORDER BY user_sequence),
         in_flight,unstarted,head_sequence,q.pending_count,(SELECT count(*) FROM scheduler_audit)
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues q",
    ).fetch_one(&f.pool).await?;
    assert_eq!(
        after,
        (vec!["retry_wait".into(), "pending".into()], 0, 0, 1, 2, 2)
    );
    let duplicate=sqlx::query(
        "UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='new-' || user_sequence,
           claimed_at=clock_timestamp(),handoff_expires_at=clock_timestamp()+interval '1 minute',
           lease_expires_at=clock_timestamp()+interval '2 minutes'",
    ).execute(&f.pool).await.unwrap_err();
    assert_eq!(
        duplicate.as_database_error().and_then(|e| e.constraint()),
        Some("scheduler_jobs_one_lease_per_fifo")
    );
    Ok(())
}

// Match the pre-recovery procedure, including verification on direct SQL replay.
const DISPLACED_HANDOFF_DDL: &str = concat!(
    include_str!("../migrations/20261216202653_record_displaced_handoffs.sql"),
    include_str!("../migrations/20261217130415_verify_and_backfill_displaced_handoffs.sql"),
);

async fn returned_handoff() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    sqlx::migrate::Migrator::new(support::migrations::Before(20261216202653))
        .await?
        .run(&f.pool)
        .await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET state='cancelled' WHERE user_sequence=1;
         UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='handoff',
           claimed_at=now()-interval '1 minute',handoff_expires_at=now()+interval '1 minute',
           lease_expires_at=now()+interval '2 minutes' WHERE user_sequence=2;
         UPDATE scheduler_user_queues SET deficit=0,visit_funded=false,pending_count=1;
         UPDATE scheduler_partitions SET in_flight=1,unstarted=1,pending_count=1;
         UPDATE scheduler_capacity SET pending_count=1;
         INSERT INTO scheduler_audit(namespace,tenant,provider,effective_user,actor,action,
                reason,previous_head_sequence,corrected_head_sequence)
         VALUES ('sample','tenant','provider','user','operator','queue-head-repaired','drift',2,1);",
    ).execute(&f.pool).await?;
    Ok(f)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn upgrade_preserves_displacement_after_the_earlier_job_left_the_fifo()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = returned_handoff().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    migrate_postgres(&f.pool).await?;
    let handoff: (bool, String) = sqlx::query_as(
        "SELECT handoff_displaced,lease_token FROM scheduler_jobs WHERE user_sequence=2",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(handoff, (true, "handoff".into()));
    let definition: (bool,String) = sqlx::query_as(
        "SELECT convalidated,pg_get_constraintdef(oid) FROM pg_constraint
         WHERE conrelid='scheduler_jobs'::regclass AND conname='scheduler_jobs_displaced_handoff_check'",
    ).fetch_one(&f.pool).await?;
    assert!(definition.0 && definition.1.contains("attempt_started_at IS NULL"));
    for invalid in [
        "UPDATE scheduler_jobs SET handoff_displaced=true WHERE user_sequence=1",
        "UPDATE scheduler_jobs SET attempt_started_at=now() WHERE user_sequence=2",
    ] {
        let err = sqlx::query(invalid).execute(&f.pool).await.unwrap_err();
        assert_eq!(
            err.as_database_error().and_then(|e| e.constraint()),
            Some("scheduler_jobs_displaced_handoff_check")
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn preflight_requires_repair_before_reaping_one_skipped_handoff()
-> Result<(), Box<dyn std::error::Error>> {
    single_lease_upgrade(20261216182700, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unique_index_cannot_hide_a_started_lease_on_a_skipped_head()
-> Result<(), Box<dyn std::error::Error>> {
    single_lease_upgrade(20261216202653, true).await
}

async fn single_lease_upgrade(
    before: i64,
    started: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::{num::NonZeroU16, time::Duration};
    use wdrr_scheduler_core::{
        ActorId, EffectiveUserId, ErrorCode, HandoffRecoveryRepository, NamespaceId, PartitionKey,
        ProviderId, QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository,
        ReconciliationLimit, RetryPolicy, StartedLeaseRecoveryRepository, TenantId,
    };
    use wdrr_scheduler_postgres::{
        PostgresHandoffRecoveryRepository, PostgresQueueRepairRepository,
        PostgresStartedLeaseRecoveryRepository, migrate_postgres,
    };
    let f = PostgresFixture::start().await?;
    sqlx::migrate::Migrator::new(support::migrations::Before(before))
        .await?
        .run(&f.pool)
        .await?;
    support::queue_drift::seed(&f).await?;
    let unstarted = i32::from(!started);
    sqlx::query("UPDATE scheduler_partitions SET in_flight=1, unstarted=$1")
        .bind(unstarted)
        .execute(&f.pool)
        .await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='original',
         claimed_at=now()-interval '3 minutes', handoff_expires_at=now()-interval '2 minutes',
         lease_expires_at=now()-interval '1 minute', previous_attempts=CASE WHEN $1 THEN 1 ELSE 0 END,
         attempt_started_at=CASE WHEN $1 THEN now()-interval '2 minutes' END WHERE user_sequence=2",
    ).bind(started).execute(&f.pool).await?;
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(error.to_string().contains("leased FIFO"), "{error}");
    let state: (i64, String, i32, i32, bool) = sqlx::query_as(
        "SELECT head_sequence,lease_token,in_flight,unstarted,
         NOT EXISTS (SELECT FROM _sqlx_migrations WHERE version >= $1)
         FROM scheduler_user_queues CROSS JOIN scheduler_partitions CROSS JOIN scheduler_jobs
         WHERE user_sequence=2",
    )
    .bind(before)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (2, "original".into(), 1, unstarted, true));

    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    let repo = PostgresQueueRepairRepository::new(f.pool.clone());
    let mut command = QueueRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample")?,
            TenantId::new("tenant")?,
            ProviderId::new("provider")?,
        ),
        effective_user: EffectiveUserId::new("user")?,
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("queue-drift")?,
        limit: ReconciliationLimit::new(1)?,
    };
    assert_eq!(
        repo.repair_queue(&command).await?,
        QueueRepairOutcome::Incomplete
    );
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(error.to_string().contains("leased FIFO"), "{error}");
    command.limit = ReconciliationLimit::new(2)?;
    assert!(matches!(repo.repair_queue(&command).await?,
        QueueRepairOutcome::Repaired { corrected, .. } if corrected.head == Some(1)));
    // A correct head alone is insufficient if the queue reports one job
    // and lease recovery would find two active rows.
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=1")
        .execute(&f.pool)
        .await?;
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(error.to_string().contains("leased FIFO"), "{error}");
    assert!(matches!(repo.repair_queue(&command).await?,
        QueueRepairOutcome::Repaired { corrected, .. } if corrected.pending == 2));
    // A valid earlier head with an outstanding later lease is recoverable.
    sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
        .execute(&f.pool)
        .await?;
    if started {
        let recovered = PostgresStartedLeaseRecoveryRepository::new(f.pool.clone())
            .recover_expired(
                NonZeroU16::MIN,
                RetryPolicy::new(2)?,
                Duration::from_secs(1),
            )
            .await?;
        assert_eq!(recovered.retried.len(), 1);
    } else {
        let recovered = PostgresHandoffRecoveryRepository::new(f.pool.clone())
            .recover_expired(NonZeroU16::MIN)
            .await?;
        assert_eq!(recovered.recovered.len(), 1);
        assert_eq!(recovered.recovered[0].truncated_credit, 1);
    }
    migrate_postgres(&f.pool).await?;
    let state: (i64, i64, i32, i32, bool) = sqlx::query_as(
        "SELECT head_sequence,deficit,in_flight,unstarted,lease_token IS NULL
         FROM scheduler_user_queues CROSS JOIN scheduler_partitions CROSS JOIN scheduler_jobs
         WHERE user_sequence=2",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (1, 0, 0, 0, true));
    Ok(())
}

async fn assert_fifo_index_refused(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let error = wdrr_scheduler_postgres::migrate_postgres(&f.pool)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("scheduler_jobs_one_lease_per_fifo"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn fifo_index_must_match_the_migration_even_after_sqlx_recorded_it()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let mut tx = f.pool.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA \"FreshSchema\"; SET LOCAL search_path = \"FreshSchema\";")
        .execute(&mut *tx)
        .await?;
    sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql("SET LOCAL search_path = DEFAULT; SET LOCAL quote_all_identifiers = on;")
        .execute(&mut *tx)
        .await?;
    sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    sqlx::query("CREATE TABLE other_jobs (LIKE scheduler_jobs)")
        .execute(&f.pool)
        .await?;
    sqlx::query("DROP INDEX scheduler_jobs_one_lease_per_fifo")
        .execute(&f.pool)
        .await?;
    for definition in [
        "other_jobs(namespace,tenant,provider,effective_user) WHERE state='leased'",
        "scheduler_jobs(namespace,tenant,provider,job_id) WHERE state='leased'",
        "scheduler_jobs(namespace,tenant,provider,effective_user,job_id) WHERE state='leased'",
        "scheduler_jobs(namespace,tenant,provider,effective_user) WHERE state='pending'",
        "scheduler_jobs(namespace,tenant,provider,effective_user)",
    ] {
        sqlx::query(&format!(
            "CREATE UNIQUE INDEX scheduler_jobs_one_lease_per_fifo ON {definition}"
        ))
        .execute(&f.pool)
        .await?;
        assert_fifo_index_refused(&f).await?;
        sqlx::query("DROP INDEX scheduler_jobs_one_lease_per_fifo")
            .execute(&f.pool)
            .await?;
    }
    // SQLx won't recreate a missing index after recording its migration.
    assert_fifo_index_refused(&f).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20261216182700_enforce_one_lease_per_fifo.sql"
    ))
    .execute(&f.pool)
    .await?;
    migrate_postgres(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn preflight_waits_for_the_sqlx_migration_lock() -> Result<(), Box<dyn std::error::Error>> {
    use sqlx::{Connection, migrate::Migrate};
    use std::time::Duration;
    use wdrr_scheduler_postgres::migrate_postgres;

    let f = PostgresFixture::start().await?;
    sqlx::migrate::Migrator::new(support::migrations::Before(20261216182700))
        .await?
        .run(&f.pool)
        .await?;
    let mut leader = f.pool.acquire().await?;
    leader.lock().await?;
    let mut tx = leader.begin().await?;
    // Without serialization, the follower reads the old catalog, waits on
    // the jobs scan, then sees the newly committed migration history.
    sqlx::query("LOCK TABLE scheduler_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let pool = f.pool.clone();
    let follower = tokio::spawn(async move { migrate_postgres(&pool).await });
    support::postgres::wait_for_lock_waiter(&mut tx).await?;
    let waiting_on: String = sqlx::query_scalar(
        "SELECT locktype FROM pg_locks WHERE NOT granted
         AND pg_backend_pid() = ANY(pg_blocking_pids(pid))",
    )
    .fetch_one(&mut *tx)
    .await?;
    sqlx::migrate!("./migrations")
        .set_locking(false)
        .run_direct(&mut *tx)
        .await?;
    tx.commit().await?;
    leader.unlock().await?;
    tokio::time::timeout(Duration::from_secs(10), follower).await???;
    assert_eq!(waiting_on, "advisory");
    // An independent backend must also be able to run the next upgrade.
    tokio::time::timeout(Duration::from_secs(10), leader.lock()).await??;
    leader.unlock().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn missing_jobs_table_is_only_fresh_without_migration_history()
-> Result<(), Box<dyn std::error::Error>> {
    use sqlx::migrate::Migrate;
    use wdrr_scheduler_postgres::migrate_postgres;

    let f = PostgresFixture::start().await?;
    let mut observer = f.pool.acquire().await?;
    observer.ensure_migrations_table().await?;
    migrate_postgres(&f.pool).await?;
    let history = observer.list_applied_migrations().await?;
    assert!(history.iter().any(|m| m.version == 20261216182700));
    sqlx::query("DROP TABLE scheduler_jobs CASCADE")
        .execute(&mut *observer)
        .await?;
    let error = migrate_postgres(&f.pool).await.unwrap_err();
    assert!(
        error.to_string().contains("missing scheduler_jobs table"),
        "{error}"
    );
    assert_eq!(
        observer.list_applied_migrations().await?.len(),
        history.len()
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), observer.lock()).await??;
    observer.unlock().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn cancelled_preflight_does_not_leave_a_session_lock_in_the_pool()
-> Result<(), Box<dyn std::error::Error>> {
    use sqlx::migrate::Migrate;
    use wdrr_scheduler_postgres::migrate_postgres;

    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    // Keep a different session for the probe so it cannot reenter a
    // leaked advisory lock on the cancelled migration connection.
    let mut probe = f.pool.acquire().await?;
    let mut blocker = f.pool.begin().await?;
    sqlx::query("LOCK TABLE scheduler_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await?;
    let pool = f.pool.clone();
    let caller = tokio::spawn(async move { migrate_postgres(&pool).await });
    support::postgres::wait_for_lock_waiter(&mut blocker).await?;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    blocker.rollback().await?;

    tokio::time::timeout(std::time::Duration::from_secs(10), probe.lock()).await??;
    probe.unlock().await?;
    Ok(())
}

const MARKER_CHECK: &str =
    "ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_displaced_handoff_check
    CHECK (NOT handoff_displaced OR (state = 'leased' AND attempt_started_at IS NULL))";
const DROP_MARKER_CHECK: &str =
    "ALTER TABLE scheduler_jobs DROP CONSTRAINT scheduler_jobs_displaced_handoff_check";

async fn assert_marker_refused(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let error = wdrr_scheduler_postgres::migrate_postgres(&f.pool)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("displaced_handoff"), "{error}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_namesake_constraint_cannot_suppress_displacement_during_upgrade()
-> Result<(), Box<dyn std::error::Error>> {
    let f = returned_handoff().await?;
    sqlx::query("ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_displaced_handoff_check CHECK (cost > 0)")
        .execute(&f.pool).await?;
    assert_marker_refused(&f).await?;
    let recorded: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM _sqlx_migrations WHERE version >= 20261216202653)",
    )
    .fetch_one(&f.pool)
    .await?;
    assert!(!recorded);

    // Reproduce an old installation which already skipped the backfill.
    sqlx::migrate::Migrator::new(support::migrations::Before(20261217130415))
        .await?
        .run(&f.pool)
        .await?;
    assert_marker_refused(&f).await?;
    let direct = sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await
        .unwrap_err();
    assert_eq!(
        direct.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23514")
    );
    let unchanged: (bool, String, i32, i32) = sqlx::query_as(
        "SELECT handoff_displaced,lease_token,in_flight,unstarted
         FROM scheduler_jobs CROSS JOIN scheduler_partitions WHERE user_sequence=2",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(unchanged, (false, "handoff".into(), 1, 1));

    sqlx::query(DROP_MARKER_CHECK).execute(&f.pool).await?;
    assert_marker_refused(&f).await?;
    sqlx::query(MARKER_CHECK).execute(&f.pool).await?;
    wdrr_scheduler_postgres::migrate_postgres(&f.pool).await?;
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT handoff_displaced FROM scheduler_jobs WHERE user_sequence=2"
        )
        .fetch_one(&f.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_matching_constraint_is_not_proof_of_a_completed_backfill()
-> Result<(), Box<dyn std::error::Error>> {
    let f = returned_handoff().await?;
    sqlx::query(
        "ALTER TABLE scheduler_jobs ADD COLUMN handoff_displaced boolean NOT NULL DEFAULT false",
    )
    .execute(&f.pool)
    .await?;
    sqlx::query(MARKER_CHECK).execute(&f.pool).await?;
    wdrr_scheduler_postgres::migrate_postgres(&f.pool).await?;
    let flags: Vec<bool> =
        sqlx::query_scalar("SELECT handoff_displaced FROM scheduler_jobs ORDER BY user_sequence")
            .fetch_all(&f.pool)
            .await?;
    assert_eq!(flags, [false, true]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn marker_column_and_constraint_are_verified_on_every_startup()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::query(DROP_MARKER_CHECK).execute(&f.pool).await?;
    assert_marker_refused(&f).await?;
    sqlx::query(&format!("{MARKER_CHECK} NOT VALID"))
        .execute(&f.pool)
        .await?;
    assert_marker_refused(&f).await?;
    sqlx::query(
        "ALTER TABLE scheduler_jobs VALIDATE CONSTRAINT scheduler_jobs_displaced_handoff_check",
    )
    .execute(&f.pool)
    .await?;
    migrate_postgres(&f.pool).await?;
    for change in [
        "DROP NOT NULL",
        "SET NOT NULL, ALTER COLUMN handoff_displaced SET DEFAULT true",
        "DROP DEFAULT",
    ] {
        sqlx::query(&format!(
            "ALTER TABLE scheduler_jobs ALTER COLUMN handoff_displaced {change}"
        ))
        .execute(&f.pool)
        .await?;
        assert_marker_refused(&f).await?;
    }
    sqlx::query("ALTER TABLE scheduler_jobs ALTER COLUMN handoff_displaced SET DEFAULT false")
        .execute(&f.pool)
        .await?;
    migrate_postgres(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn direct_backfill_distinguishes_a_new_claim_and_a_count_only_repair()
-> Result<(), Box<dyn std::error::Error>> {
    let f = returned_handoff().await?;
    // The earlier repair was on a different claim. A later count correction
    // alone cannot establish that this handoff lost its funded visit.
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET claimed_at=clock_timestamp(),lease_token='new-token'
         WHERE user_sequence=2;
         INSERT INTO scheduler_audit(namespace,tenant,provider,effective_user,actor,action,
            reason,previous_queue_head,corrected_queue_head,previous_queue_pending,corrected_queue_pending)
         VALUES ('sample','tenant','provider','user','operator','queue-state-repaired','drift',1,1,3,2);",
    ).execute(&f.pool).await?;
    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    let snapshot = || {
        sqlx::query_as::<_, (bool, String, String)>(
            "SELECT handoff_displaced,lease_token,xmin::text
             FROM scheduler_jobs WHERE user_sequence=2",
        )
        .fetch_one(&f.pool)
    };
    assert!(!snapshot().await?.0);

    // Only the forward migration can fill a missed marker once the original
    // constraint exists. Replaying it must leave a marked row untouched.
    sqlx::query(
        "INSERT INTO scheduler_audit(namespace,tenant,provider,effective_user,actor,action,
            reason,previous_queue_head,corrected_queue_head,previous_queue_pending,corrected_queue_pending)
         VALUES ('sample','tenant','provider','user','operator','queue-state-repaired','drift',2,1,2,2)",
    ).execute(&f.pool).await?;
    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    let marked = snapshot().await?;
    assert!(marked.0);
    assert_eq!(marked.1, "new-token");
    sqlx::raw_sql(DISPLACED_HANDOFF_DDL)
        .execute(&f.pool)
        .await?;
    wdrr_scheduler_postgres::migrate_postgres(&f.pool).await?;
    assert_eq!(snapshot().await?, marked);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn migration_cannot_borrow_tables_or_history_from_another_installation()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;

    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::raw_sql("CREATE SCHEMA app; CREATE SCHEMA parked;")
        .execute(&f.pool)
        .await?;
    let connect = |path| {
        let options = (*f.pool.connect_options())
            .clone()
            .options([("search_path", path)]);
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
    };
    let app = connect("app").await?;
    migrate_postgres(&app).await?;
    let mixed = connect("app,public").await?;
    migrate_postgres(&mixed).await?;

    // Both installations have a valid SQLx ledger and unique lease index.
    // Moving a table out of app makes an unqualified lookup fall through.
    for table in [
        "scheduler_jobs",
        "_sqlx_migrations",
        "scheduler_user_queues",
        "scheduler_audit_reporting_deliveries",
    ] {
        sqlx::query(&format!("ALTER TABLE app.{table} SET SCHEMA parked"))
            .execute(&app)
            .await?;
        let error = migrate_postgres(&mixed).await.unwrap_err();
        assert!(
            error.to_string().contains(table) && error.to_string().contains("schema"),
            "{error}"
        );
        sqlx::query(&format!("ALTER TABLE parked.{table} SET SCHEMA app"))
            .execute(&app)
            .await?;
        migrate_postgres(&mixed).await?;
    }
    migrate_postgres(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn preflight_rejects_shadowed_tables_and_an_entire_fallback_installation()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    wdrr_scheduler_postgres::migrate_postgres(&f.pool).await?;
    for setup in [
        "CREATE TEMP TABLE _sqlx_migrations (LIKE public._sqlx_migrations)",
        "CREATE SCHEMA app; SET LOCAL search_path = app,public",
    ] {
        let mut tx = f.pool.begin().await?;
        sqlx::raw_sql(setup).execute(&mut *tx).await?;
        let error = sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
            .execute(&mut *tx)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("23514")
        );
        tx.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn preflight_requires_each_table_only_after_its_creating_migration()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    // Reporting tables are still absent on this legitimate upgrade path.
    sqlx::migrate::Migrator::new(support::migrations::Before(20261207163821))
        .await?
        .run(&f.pool)
        .await?;
    migrate_postgres(&f.pool).await?;
    let history: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations WHERE success")
        .fetch_one(&f.pool)
        .await?;
    for table in [
        "scheduler_capacity",
        "scheduler_partitions",
        "scheduler_user_rates",
        "scheduler_user_queues",
        "scheduler_jobs",
        "scheduler_outbox",
        "scheduler_audit",
        "scheduler_audit_reporting_state",
        "scheduler_audit_reporting_deliveries",
    ] {
        sqlx::query(&format!(
            "ALTER TABLE {table} RENAME TO temporarily_missing"
        ))
        .execute(&f.pool)
        .await?;
        let error = migrate_postgres(&f.pool).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("missing {table} table")),
            "{error}"
        );
        sqlx::query(&format!(
            "ALTER TABLE temporarily_missing RENAME TO {table}"
        ))
        .execute(&f.pool)
        .await?;
    }
    migrate_postgres(&f.pool).await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM _sqlx_migrations WHERE success")
            .fetch_one(&f.pool)
            .await?,
        history
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn preflight_rejects_unusable_tables_and_disabled_capture_after_migration()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    for (damage, name) in [
        (
            "ALTER TABLE scheduler_outbox RENAME TO intact;
          CREATE VIEW scheduler_outbox AS SELECT * FROM intact LIMIT 0",
            "scheduler_outbox",
        ),
        (
            "ALTER TABLE scheduler_audit DISABLE TRIGGER scheduler_audit_capture_reporting",
            "scheduler_audit_capture_reporting",
        ),
        (
            "DROP TRIGGER scheduler_terminal_time ON scheduler_jobs",
            "scheduler_terminal_time",
        ),
        (
            "DELETE FROM scheduler_audit_reporting_state",
            "scheduler_audit_reporting_state",
        ),
    ] {
        let mut tx = f.pool.begin().await?;
        sqlx::raw_sql(damage).execute(&mut *tx).await?;
        let error = sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
            .execute(&mut *tx)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(name), "{error}");
        tx.rollback().await?;
    }
    migrate_postgres(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn preflight_rejects_impossible_counts_and_unallocated_successors_of_a_lease()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "UPDATE scheduler_user_queues SET head_sequence=1;
         UPDATE scheduler_jobs SET state='leased', lease_owner='worker', lease_token='token',
             claimed_at=now(), handoff_expires_at=now()+interval '1 minute',
             lease_expires_at=now()+interval '2 minutes' WHERE user_sequence=1;
         UPDATE scheduler_jobs SET user_sequence=3 WHERE user_sequence=2;",
    )
    .execute(&f.pool)
    .await?;
    for (next, pending) in [(3_i64, 2_i64), (4, 3)] {
        sqlx::query("UPDATE scheduler_user_queues SET next_sequence=$1, pending_count=$2")
            .bind(next)
            .bind(pending)
            .execute(&f.pool)
            .await?;
        let error = migrate_postgres(&f.pool).await.unwrap_err();
        assert!(error.to_string().contains("leased FIFO"), "{error}");
    }
    // An inactive gap in an otherwise valid FIFO must remain legal.
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2")
        .execute(&f.pool)
        .await?;
    migrate_postgres(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn scheduler_timestamps_fit_the_binary_decoder_after_install_and_replay()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::migrate_postgres;
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    support::queue_drift::seed(&f).await?;
    sqlx::raw_sql(
        "INSERT INTO scheduler_user_rates(scope, namespace, tenant, provider, effective_user, start_interval_us)
            VALUES ('provider','sample','tenant','provider','user',1);
         INSERT INTO scheduler_outbox(delivery_id, job_id, transition_version, event_type, payload_version, body)
            VALUES ('delivery','job-1',1,'job.event',1,''::bytea);
         INSERT INTO scheduler_audit(scope, actor, action) VALUES ('global','operator','sample');
         UPDATE scheduler_jobs SET ready_at=TIMESTAMPTZ '262142-12-31 23:59:59.999999+00';",
    )
    .execute(&f.pool).await?;
    for replay in [false, true] {
        if replay {
            sqlx::raw_sql(include_str!(
                "../migrations/20261217193010_bound_decoded_timestamps.sql"
            ))
            .execute(&f.pool)
            .await?;
            migrate_postgres(&f.pool).await?;
        }
        let ready: chrono::DateTime<chrono::Utc> =
            sqlx::query_scalar("SELECT ready_at FROM scheduler_jobs WHERE job_id='job-1'")
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(
            ready.timestamp_micros(),
            chrono::DateTime::<chrono::Utc>::MAX_UTC.timestamp_micros()
        );
        for (table, column) in [
            ("scheduler_jobs", "ready_at"),
            ("scheduler_partitions", "provider_next_slot_at"),
            ("scheduler_user_rates", "next_allowed_at"),
            ("scheduler_outbox", "created_at"),
            ("scheduler_audit_reporting_deliveries", "enqueued_at"),
        ] {
            let mut tx = f.pool.begin().await?;
            let check = format!("{table}_timestamp_range");
            sqlx::query(&format!(
                "ALTER TABLE {table} DROP CONSTRAINT {check}, ADD CONSTRAINT {check} CHECK (true)"
            ))
            .execute(&mut *tx)
            .await?;
            let error = sqlx::query(include_str!("../src/fifo_lease_preflight.sql"))
                .execute(&mut *tx)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(&check), "{error}");
            tx.rollback().await?;
            for value in ["-infinity", "infinity", "262143-01-01 00:00:00+00"] {
                let error = sqlx::query(&format!(
                    "UPDATE {table} SET {column}=$1::text::timestamptz"
                ))
                .bind(value)
                .execute(&f.pool)
                .await
                .unwrap_err();
                assert_eq!(
                    error.as_database_error().and_then(|e| e.constraint()),
                    Some(format!("{table}_timestamp_range").as_str()),
                    "{table}.{column} {value}: {error}",
                );
            }
        }
    }
    Ok(())
}
