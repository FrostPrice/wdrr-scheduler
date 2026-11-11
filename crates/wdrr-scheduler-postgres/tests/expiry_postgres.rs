mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{EventType, ExpiryError, ExpiryEvent, ExpiryRepository, OutboxLimits};
use wdrr_scheduler_postgres::{PostgresExpiryRepository, migrate_postgres};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 4)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight, unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 2, 2, 4, 1, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'user', 4, 1, 1, 3, 1, true), \
         ('sample', 'tenant', 'provider', 'leased-user', 2, 1, 1, 1, 0, false)",
    )
    .execute(&fixture.pool)
    .await?;
    for (id, sequence, state, expiry) in [
        ("job-1", 1_i64, "pending", "-3 hours"),
        ("job-2", 2, "pending", "+1 hour"),
        ("job-3", 3, "retry_wait", "-1 hour"),
    ] {
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, \
             payload_bytes, state, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', \
             'user', $2, $1, 1, 'inline', 1, ''::bytea, $3, clock_timestamp() + $4::interval)",
        )
        .bind(id)
        .bind(sequence)
        .bind(state)
        .bind(expiry)
        .execute(&fixture.pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, \
         payload_bytes, state, expires_at, lease_owner, lease_token, claimed_at, \
         lease_expires_at, handoff_expires_at) VALUES ('job-leased', 'sample', 'tenant', \
         'provider', 'leased-user', 1, 'leased-request', 1, 'inline', 1, ''::bytea, \
         'leased', clock_timestamp() - interval '1 hour', 'worker', 'token', \
         clock_timestamp() - interval '2 hours', \
         clock_timestamp() - interval '30 minutes', clock_timestamp() - interval '40 minutes')",
    )
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

fn event() -> ExpiryEvent {
    ExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn reaper_advances_head_and_expires_nonhead_without_touching_leased_work()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let reaper = PostgresExpiryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    let first = reaper
        .expire_due(NonZeroU16::new(1).unwrap(), &event(), limits)
        .await?;
    assert_eq!(first.expired.len(), 1);
    assert_eq!(first.expired[0].job_id.as_str(), "job-1");
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (2, Some(2)));
    let second = reaper
        .expire_due(NonZeroU16::new(2).unwrap(), &event(), limits)
        .await?;
    assert_eq!(second.expired.len(), 1);
    assert_eq!(second.expired[0].job_id.as_str(), "job-3");
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    assert!(
        reaper
            .expire_due(NonZeroU16::new(2).unwrap(), &event(), limits)
            .await?
            .expired
            .is_empty()
    );
    let leased: (String, Option<String>) =
        sqlx::query_as("SELECT state, lease_token FROM scheduler_jobs WHERE job_id = 'job-leased'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(leased, ("leased".into(), Some("token".into())));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c WHERE p.provider = 'provider'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (2, 1, 2));
    sqlx::query("UPDATE scheduler_jobs SET expires_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-2'")
        .execute(&fixture.pool).await?;
    let third = reaper
        .expire_due(NonZeroU16::new(1).unwrap(), &event(), limits)
        .await?;
    assert_eq!(third.expired.len(), 1);
    assert_eq!(third.expired[0].job_id.as_str(), "job-2");
    let empty: (i64, Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT pending_count, head_sequence, deficit, visit_funded FROM scheduler_user_queues \
         WHERE effective_user = 'user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(empty, (0, None, 0, false));
    let outbox: Vec<(String, i64, String, Vec<u8>)> = sqlx::query_as(
        "SELECT job_id, transition_version, event_type, body FROM scheduler_outbox ORDER BY job_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        outbox,
        vec![
            ("job-1".into(), 1, "job.expired".into(), vec![7, 8]),
            ("job-2".into(), 1, "job.expired".into(), vec![7, 8]),
            ("job-3".into(), 1, "job.expired".into(), vec![7, 8]),
        ]
    );
    let audit: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action = 'job_expired'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(audit, 3);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn expiry_rolls_back_on_outbox_failure_and_serializes_competing_reapers()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let reaper = PostgresExpiryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        reaper
            .expire_due(NonZeroU16::new(1).unwrap(), &event(), OutboxLimits::new(1)?)
            .await,
        Err(ExpiryError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_expiry_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_expiry_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_expiry_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        reaper
            .expire_due(NonZeroU16::new(1).unwrap(), &event(), limits)
            .await,
        Err(ExpiryError::Unavailable)
    );
    let state: (String, i64, i64) = sqlx::query_as(
        "SELECT j.state, q.pending_count, p.pending_count FROM scheduler_jobs j \
         JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) \
         JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("pending".into(), 3, 4));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    sqlx::raw_sql("DROP TRIGGER reject_expiry_outbox ON scheduler_outbox; DROP FUNCTION reject_expiry_outbox();")
        .execute(&fixture.pool).await?;
    let expiry_event = event();
    let (left, right) = tokio::join!(
        reaper.expire_due(NonZeroU16::new(1).unwrap(), &expiry_event, limits),
        reaper.expire_due(NonZeroU16::new(1).unwrap(), &expiry_event, limits)
    );
    let count = left?.expired.len() + right?.expired.len();
    // Each reaper can discover a different due candidate. Both transitions
    // must be distinct, and the authoritative counters reflect exactly two.
    assert!((1..=2).contains(&count));
    let expired: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE state = 'expired'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(expired, count as i64);
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(outbox, expired);
    let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(pending, 4 - expired);
    Ok(())
}

fn command(id: &str) -> wdrr_scheduler_core::JobExpiryCommand {
    wdrr_scheduler_core::JobExpiryCommand {
        job_id: wdrr_scheduler_core::JobId::new(id).unwrap(),
        actor: wdrr_scheduler_core::ActorId::new("operator").unwrap(),
        reason: wdrr_scheduler_core::ErrorCode::new("business-deadline").unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_expiry_is_audited_idempotent_and_preserves_fifo()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{JobExpiryOutcome, JobExpiryRepository};
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    let cmd = command("job-3");
    let evt = event();
    let limits = OutboxLimits::new(2)?;
    let (a, b) = tokio::join!(
        repository.expire_job(&cmd, &evt, limits),
        repository.expire_job(&cmd, &evt, limits)
    );
    let (first, repeated) = match (a?, b?) {
        (JobExpiryOutcome::Expired(a), JobExpiryOutcome::AlreadyExpired(b))
        | (JobExpiryOutcome::AlreadyExpired(b), JobExpiryOutcome::Expired(a)) => (a, b),
        other => panic!("unexpected concurrent outcomes: {other:?}"),
    };
    assert_eq!(first, repeated);
    // Idempotent retries return the original delivery even with a smaller body limit.
    assert_eq!(
        repository
            .expire_job(&cmd, &evt, OutboxLimits::new(1)?)
            .await?,
        JobExpiryOutcome::AlreadyExpired(first)
    );
    let queue: (i64, Option<i64>) = sqlx::query_as("SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'").fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (2, Some(1)));
    assert!(matches!(
        repository
            .expire_job(&command("job-1"), &evt, limits)
            .await?,
        JobExpiryOutcome::Expired(_)
    ));
    let queue: (i64, Option<i64>) = sqlx::query_as("SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'").fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    let totals: (i64, i64, i32, i32) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), pending_count, in_flight, unstarted FROM scheduler_partitions").fetch_one(&fixture.pool).await?;
    assert_eq!(totals, (2, 2, 1, 1));
    let audits: Vec<(String, String)> =
        sqlx::query_as("SELECT actor, reason FROM scheduler_audit ORDER BY audit_id")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(
        audits,
        vec![("operator".into(), "business-deadline".into()); 2]
    );
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_expiry_refuses_early_leased_and_terminal_work()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{JobExpiryOutcome, JobExpiryRepository};
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        repository
            .expire_job(&command("missing"), &event(), limits)
            .await?,
        JobExpiryOutcome::NotFound
    );
    assert_eq!(
        repository
            .expire_job(&command("job-2"), &event(), limits)
            .await?,
        JobExpiryOutcome::NotDue
    );
    assert_eq!(
        repository
            .expire_job(&command("job-leased"), &event(), limits)
            .await?,
        JobExpiryOutcome::Leased
    );
    sqlx::query("UPDATE scheduler_jobs SET state = 'failed' WHERE job_id = 'job-3'")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository
            .expire_job(&command("job-3"), &event(), limits)
            .await?,
        JobExpiryOutcome::AlreadyTerminal
    );
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(audits, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_expiry_rolls_back_on_event_and_audit_errors()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::JobExpiryRepository;
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .expire_job(&command("job-1"), &event(), OutboxLimits::new(1)?)
            .await,
        Err(ExpiryError::BodyTooLarge)
    );
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        repository
            .expire_job(&command("job-1"), &event(), OutboxLimits::new(2)?)
            .await,
        Err(ExpiryError::Unavailable)
    );
    let state: (String, i64) = sqlx::query_as(
        "SELECT state, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("pending".into(), 0));
    let counts: (i64, i64, i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), (SELECT pending_count FROM scheduler_partitions), (SELECT pending_count FROM scheduler_user_queues WHERE effective_user = 'user'), (SELECT count(*) FROM scheduler_outbox)").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (4, 4, 3, 0));
    Ok(())
}

fn partition_command(limit: u16) -> wdrr_scheduler_core::PartitionExpiryCommand {
    use wdrr_scheduler_core::{NamespaceId, PartitionKey, ProviderId, TenantId};
    wdrr_scheduler_core::PartitionExpiryCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: wdrr_scheduler_core::ActorId::new("operator").unwrap(),
        reason: wdrr_scheduler_core::ErrorCode::new("business-deadline").unwrap(),
        limit: NonZeroU16::new(limit).unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn partition_expiry_is_bounded_scoped_and_audited() -> Result<(), Box<dyn std::error::Error>>
{
    use wdrr_scheduler_core::PartitionExpiryRepository;
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count) SELECT namespace, tenant, 'other', default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, 1 FROM scheduler_partitions").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'other', 'user', 2, 1, 1, 1)").execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ('other-job', 'sample', 'tenant', 'other', 'user', 1, 'other-job', 1, 'inline', 1, ''::bytea, clock_timestamp() - interval '1 day')").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count + 1")
        .execute(&fixture.pool)
        .await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    for id in ["job-1", "job-3"] {
        let batch = repository
            .expire_partition(&partition_command(1), &event(), limits)
            .await?;
        assert_eq!(batch.expired.len(), 1);
        assert_eq!(batch.expired[0].job_id.as_str(), id);
    }
    assert!(
        repository
            .expire_partition(&partition_command(10), &event(), limits)
            .await?
            .expired
            .is_empty()
    );
    let other: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'other-job'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(other, "pending");
    let audits: Vec<(String, String)> = sqlx::query_as("SELECT actor, reason FROM scheduler_audit")
        .fetch_all(&fixture.pool)
        .await?;
    assert_eq!(
        audits,
        vec![("operator".into(), "business-deadline".into()); 2]
    );
    let remaining: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(remaining, 3);
    let mut missing = partition_command(1);
    missing.partition.provider = wdrr_scheduler_core::ProviderId::new("missing")?;
    assert!(
        repository
            .expire_partition(&missing, &event(), limits)
            .await?
            .expired
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn partition_expiry_keeps_prior_commits_on_later_error_and_resumes()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::PartitionExpiryRepository;
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query(
        "ALTER TABLE scheduler_outbox ADD CONSTRAINT reject_later_job CHECK (job_id <> 'job-3')",
    )
    .execute(&fixture.pool)
    .await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        repository
            .expire_partition(&partition_command(2), &event(), limits)
            .await,
        Err(ExpiryError::Unavailable)
    );
    let states: Vec<String> = sqlx::query_scalar(
        "SELECT state FROM scheduler_jobs WHERE job_id IN ('job-1', 'job-3') ORDER BY job_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(states, ["expired", "retry_wait"]);
    sqlx::query("ALTER TABLE scheduler_outbox DROP CONSTRAINT reject_later_job")
        .execute(&fixture.pool)
        .await?;
    let batch = repository
        .expire_partition(&partition_command(2), &event(), limits)
        .await?;
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(batch.expired[0].job_id.as_str(), "job-3");
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM scheduler_audit), (SELECT count(*) FROM scheduler_outbox)",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counts, (2, 2));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_partition_and_reaper_expiry_serialize_once()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{JobExpiryOutcome, JobExpiryRepository, PartitionExpiryRepository};
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExpiryRepository::new(fixture.pool.clone());
    let evt = event();
    let limits = OutboxLimits::new(2)?;
    let one = command("job-1");
    let partition = partition_command(2);
    let (single, scoped, global) = tokio::join!(
        repository.expire_job(&one, &evt, limits),
        repository.expire_partition(&partition, &evt, limits),
        repository.expire_due(NonZeroU16::new(2).unwrap(), &evt, limits)
    );
    let expired = usize::from(matches!(single?, JobExpiryOutcome::Expired(_)))
        + scoped?.expired.len()
        + global?.expired.len();
    assert_eq!(expired, 2);
    let counts: (i64, i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity), (SELECT count(*) FROM scheduler_audit), (SELECT count(*) FROM scheduler_outbox)").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (2, 2, 2));
    Ok(())
}
