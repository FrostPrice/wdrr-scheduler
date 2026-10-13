mod support {
    pub mod postgres;
}

use std::time::Duration;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, CounterRepairError, CounterRepairOutcome, ErrorCode, GlobalCapacityRepairCommand,
    GlobalCapacityRepairRepository, NamespaceId, PartitionCounterRepairCommand,
    PartitionCounterRepairRepository, PartitionCounterValues, PartitionKey, ProviderId,
    ReconciliationLimit, TenantId,
};
use wdrr_scheduler_postgres::{PostgresCounterRepairRepository, migrate_postgres};

fn partition_command(limit: u16) -> PartitionCounterRepairCommand {
    PartitionCounterRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("counter-drift").unwrap(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}

fn global_command(limit: u16) -> GlobalCapacityRepairCommand {
    GlobalCapacityRepairCommand {
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("counter-drift").unwrap(),
        limit: ReconciliationLimit::new(limit).unwrap(),
    }
}

fn values(pending: u64, in_flight: u32, unstarted: u32) -> PartitionCounterValues {
    PartitionCounterValues {
        pending,
        in_flight,
        unstarted,
    }
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 5)")
        .execute(&fixture.pool)
        .await?;
    for (provider, pending, in_flight, unstarted) in
        [("provider", 4_i64, 2_i32, 1_i32), ("other", 1, 1, 1)]
    {
        sqlx::query(
            "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
             user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
             max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
             provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight, unstarted) \
             VALUES ('sample', 'tenant', $1, 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 3, 2, $2, $3, $4)",
        ).bind(provider).bind(pending).bind(in_flight).bind(unstarted)
            .execute(&fixture.pool).await?;
    }
    for (job, provider, state, started) in [
        ("pending-job", "provider", "pending", false),
        ("retry-job", "provider", "retry_wait", false),
        ("started-job", "provider", "leased", true),
        ("unstarted-job", "provider", "leased", false),
        ("other-job", "other", "leased", false),
    ] {
        sqlx::query(
            "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
             next_sequence, head_sequence, weight, pending_count, deficit, visit_funded, held) \
             VALUES ('sample', 'tenant', $1, $2, 2, 1, 1, 1, 1, true, true)",
        )
        .bind(provider)
        .bind(job)
        .execute(&fixture.pool)
        .await?;
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, \
             payload_bytes, state, expires_at) VALUES ($1, 'sample', 'tenant', $2, $1, 1, $1, \
             1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
        )
        .bind(job)
        .bind(provider)
        .execute(&fixture.pool)
        .await?;
        if state == "leased" {
            // Expired leases still reserve capacity until durable recovery.
            sqlx::query(
                "UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', \
                 lease_token = job_id, claimed_at = clock_timestamp() - interval '3 minutes', \
                 handoff_expires_at = clock_timestamp() - interval '2 minutes', \
                 lease_expires_at = clock_timestamp() - interval '1 minute' WHERE job_id = $1",
            )
            .bind(job)
            .execute(&fixture.pool)
            .await?;
        } else {
            sqlx::query("UPDATE scheduler_jobs SET state = $2 WHERE job_id = $1")
                .bind(job)
                .bind(state)
                .execute(&fixture.pool)
                .await?;
        }
        if started {
            sqlx::query(
                "UPDATE scheduler_jobs SET previous_attempts = 1, \
                 attempt_started_at = clock_timestamp() - interval '150 seconds' WHERE job_id = $1",
            )
            .bind(job)
            .execute(&fixture.pool)
            .await?;
        }
    }
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at) VALUES ('terminal-job', 'sample', 'tenant', 'provider', 'pending-job', \
         2, 'terminal-job', 1, 'inline', 1, ''::bytea, 'succeeded', clock_timestamp())",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "UPDATE scheduler_user_queues SET next_sequence = 3 WHERE effective_user = 'pending-job'",
    )
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

async fn counters(fixture: &PostgresFixture) -> Result<(i64, i32, i32, i64), sqlx::Error> {
    sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c WHERE p.provider = 'provider'",
    )
    .fetch_one(&fixture.pool)
    .await
}

async fn audits(fixture: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn partition_repair_is_scoped_and_serializes_duplicate_corrections()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count = 1, in_flight = 0, unstarted = 0 WHERE provider = 'provider'")
        .execute(&fixture.pool).await?;
    let jobs_before: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id)::text FROM scheduler_jobs j",
    )
    .fetch_one(&fixture.pool)
    .await?;
    let queues_before: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(q) ORDER BY provider, effective_user)::text FROM scheduler_user_queues q",
    ).fetch_one(&fixture.pool).await?;
    let repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    let command = partition_command(4);
    let (first, second) = tokio::join!(
        repository.repair_partition_counters(&command),
        repository.repair_partition_counters(&command),
    );
    let repaired = CounterRepairOutcome::Repaired {
        previous: values(1, 0, 0),
        corrected: values(4, 2, 1),
    };
    let results = [first?, second?];
    assert!(results.contains(&repaired));
    assert!(results.contains(&CounterRepairOutcome::AlreadyCorrect));
    assert_eq!(counters(&fixture).await?, (4, 2, 1, 5));
    let other: (i64, i32, i32) = sqlx::query_as(
        "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions WHERE provider = 'other'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(other, (1, 1, 1));
    let jobs_after: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id)::text FROM scheduler_jobs j",
    )
    .fetch_one(&fixture.pool)
    .await?;
    let queues_after: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(q) ORDER BY provider, effective_user)::text FROM scheduler_user_queues q",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(jobs_after, jobs_before);
    assert_eq!(queues_after, queues_before);
    let audit: (String, String, String, String, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT scope, provider, actor, reason, previous_pending_count, corrected_pending_count, \
         previous_in_flight, corrected_in_flight, previous_unstarted, corrected_unstarted \
         FROM scheduler_audit WHERE action = 'partition-counters-repaired'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        audit,
        (
            "partition".into(),
            "provider".into(),
            "operator".into(),
            "counter-drift".into(),
            1,
            4,
            0,
            2,
            0,
            1
        )
    );
    assert_eq!(audits(&fixture).await?, 1);
    // Replaying the new migration preserves populated before/after audit fields.
    sqlx::raw_sql(include_str!(
        "../migrations/20261013182744_record_counter_repair_audit.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    migrate_postgres(&fixture.pool).await?;
    let preserved: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT previous_pending_count, corrected_pending_count, previous_in_flight, \
         corrected_in_flight, previous_unstarted, corrected_unstarted FROM scheduler_audit",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(preserved, (1, 4, 0, 2, 0, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn global_repair_counts_jobs_across_partitions_and_audits_once()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = 8")
        .execute(&fixture.pool)
        .await?;
    // Global correction must use authoritative jobs, not denormalized partition sums.
    sqlx::query("UPDATE scheduler_partitions SET pending_count = 2 WHERE provider = 'provider'")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    let command = global_command(5);
    let (first, second) = tokio::join!(
        repository.repair_global_capacity(&command),
        repository.repair_global_capacity(&command),
    );
    let results = [first?, second?];
    assert!(results.contains(&CounterRepairOutcome::Repaired {
        previous: 8,
        corrected: 5
    }));
    assert!(results.contains(&CounterRepairOutcome::AlreadyCorrect));
    assert_eq!(counters(&fixture).await?, (2, 2, 1, 5));
    let audit: (String, bool, String, String, i64, i64, bool) = sqlx::query_as(
        "SELECT scope, namespace IS NULL AND tenant IS NULL AND provider IS NULL, actor, reason, \
         previous_pending_count, corrected_pending_count, previous_in_flight IS NULL \
         AND corrected_in_flight IS NULL AND previous_unstarted IS NULL AND corrected_unstarted IS NULL \
         FROM scheduler_audit WHERE action = 'global-capacity-repaired'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(
        audit,
        (
            "global".into(),
            true,
            "operator".into(),
            "counter-drift".into(),
            8,
            5,
            true
        )
    );
    assert_eq!(audits(&fixture).await?, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn missing_incomplete_and_over_limit_scopes_are_refused_without_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    let repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .repair_partition_counters(&partition_command(4))
            .await?,
        CounterRepairOutcome::NotFound
    );
    assert_eq!(
        repository
            .repair_global_capacity(&global_command(5))
            .await?,
        CounterRepairOutcome::NotFound
    );
    seed(&fixture).await?;
    assert_eq!(
        repository
            .repair_partition_counters(&partition_command(3))
            .await?,
        CounterRepairOutcome::Incomplete
    );
    assert_eq!(
        repository
            .repair_global_capacity(&global_command(4))
            .await?,
        CounterRepairOutcome::Incomplete
    );
    assert_eq!(counters(&fixture).await?, (4, 2, 1, 5));
    for (update, clear_start_marker) in [
        (
            "UPDATE scheduler_partitions SET pending_count = 2, max_pending = 3 WHERE provider = 'provider'",
            false,
        ),
        (
            "UPDATE scheduler_partitions SET max_pending = 10, in_flight = 0, unstarted = 0, max_unstarted = 1, max_in_flight = 1 WHERE provider = 'provider'",
            false,
        ),
        (
            "UPDATE scheduler_partitions SET max_in_flight = 3 WHERE provider = 'provider'",
            true,
        ),
    ] {
        sqlx::query(update).execute(&fixture.pool).await?;
        // In the last case two leased jobs are unstarted, exceeding max_unstarted.
        if clear_start_marker {
            sqlx::query(
                "UPDATE scheduler_jobs SET attempt_started_at = NULL WHERE job_id = 'started-job'",
            )
            .execute(&fixture.pool)
            .await?;
        }
        assert_eq!(
            repository
                .repair_partition_counters(&partition_command(4))
                .await?,
            CounterRepairOutcome::ExceedsLimits
        );
    }
    sqlx::query("UPDATE scheduler_capacity SET pending_count = 1, max_pending = 4")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository
            .repair_global_capacity(&global_command(5))
            .await?,
        CounterRepairOutcome::ExceedsLimits
    );
    assert_eq!(counters(&fixture).await?, (2, 0, 0, 1));
    assert_eq!(audits(&fixture).await?, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn empty_scopes_can_be_corrected_without_changing_queue_state()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query(
        "UPDATE scheduler_jobs SET state = 'sidelined', lease_owner = NULL, lease_token = NULL, \
         claimed_at = NULL, lease_expires_at = NULL, handoff_expires_at = NULL, attempt_started_at = NULL",
    ).execute(&fixture.pool).await?;
    let repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .repair_partition_counters(&partition_command(1))
            .await?,
        CounterRepairOutcome::Repaired {
            previous: values(4, 2, 1),
            corrected: values(0, 0, 0),
        }
    );
    assert_eq!(
        repository
            .repair_global_capacity(&global_command(1))
            .await?,
        CounterRepairOutcome::Repaired {
            previous: 5,
            corrected: 0
        }
    );
    assert_eq!(
        repository
            .repair_partition_counters(&partition_command(1))
            .await?,
        CounterRepairOutcome::AlreadyCorrect
    );
    assert_eq!(
        repository
            .repair_global_capacity(&global_command(1))
            .await?,
        CounterRepairOutcome::AlreadyCorrect
    );
    assert_eq!(counters(&fixture).await?, (0, 0, 0, 0));
    let held_queues: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_user_queues WHERE pending_count = 1 AND head_sequence = 1 AND held",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(held_queues, 5);
    assert_eq!(audits(&fixture).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_failure_rolls_back_both_counter_repairs() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count = 1, in_flight = 0, unstarted = 0 WHERE provider = 'provider'")
        .execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = 8")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .repair_partition_counters(&partition_command(4))
            .await,
        Err(CounterRepairError::Unavailable)
    );
    assert_eq!(
        repository.repair_global_capacity(&global_command(5)).await,
        Err(CounterRepairError::Unavailable)
    );
    assert_eq!(counters(&fixture).await?, (1, 0, 0, 8));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn both_repairs_recount_after_waiting_for_normal_writer_locks()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count = 1, in_flight = 0, unstarted = 0 WHERE provider = 'provider'")
        .execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = 8")
        .execute(&fixture.pool)
        .await?;
    let mut writer = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions WHERE provider = 'provider' FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let partition_repository = PostgresCounterRepairRepository::new(fixture.pool.clone());
    let global_repository = partition_repository.clone();
    let partition_repair = tokio::spawn(async move {
        partition_repository
            .repair_partition_counters(&partition_command(4))
            .await
    });
    let global_repair = tokio::spawn(async move {
        global_repository
            .repair_global_capacity(&global_command(5))
            .await
    });
    // Observe actual lock contention before committing the competing writer.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND wait_event_type = 'Lock' AND (query LIKE 'SELECT pending_count AS pending,%' \
                 OR query LIKE 'SELECT pending_count, max_pending FROM scheduler_capacity%')",
            )
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
            if waiting == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    sqlx::query("UPDATE scheduler_jobs SET state = 'succeeded' WHERE job_id = 'pending-job'")
        .execute(&mut *writer)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count = 0, head_sequence = NULL WHERE effective_user = 'pending-job'")
        .execute(&mut *writer).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count = pending_count - 1 WHERE provider = 'provider'")
        .execute(&mut *writer).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count - 1")
        .execute(&mut *writer)
        .await?;
    writer.commit().await?;
    assert_eq!(
        partition_repair.await??,
        CounterRepairOutcome::Repaired {
            previous: values(0, 0, 0),
            corrected: values(3, 2, 1)
        }
    );
    assert_eq!(
        global_repair.await??,
        CounterRepairOutcome::Repaired {
            previous: 7,
            corrected: 4
        }
    );
    assert_eq!(counters(&fixture).await?, (3, 2, 1, 4));
    assert_eq!(audits(&fixture).await?, 2);
    Ok(())
}
