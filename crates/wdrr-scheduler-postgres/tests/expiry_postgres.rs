mod support {
    pub mod postgres;
    pub mod release;
    pub mod transaction_retry;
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
    fixture.reject_audit_inserts().await?;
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

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
use wdrr_scheduler_core::{
    CancellationCommand, CancellationRepository, EffectiveUserId, JobExpiryOutcome,
    JobExpiryRepository, JobId, JobInspectionScope, NamespaceId, PartitionExpiryCommand,
    PartitionExpiryRepository, PartitionKey, ProviderId, ScopedJobExpiryCommand,
    ScopedJobExpiryRepository, TenantId,
};
use wdrr_scheduler_postgres::PostgresCancellationRepository;

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn scoped(id: &str, user: &str) -> ScopedJobExpiryCommand {
    ScopedJobExpiryCommand {
        scope: JobInspectionScope {
            partition: key(),
            effective_user: EffectiveUserId::new(user).unwrap(),
            job_id: JobId::new(id).unwrap(),
        },
        actor: command(id).actor,
        reason: command(id).reason,
    }
}
async fn retry_fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    Ok(f)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiry_conflicts_commit_one_scoped_or_single_receipt()
-> Result<(), Box<dyn std::error::Error>> {
    for is_scoped in [false, true] {
        let f = retry_fixture().await?;
        inject(
            &f,
            if is_scoped { "audit" } else { "outbox" },
            if is_scoped { "40P01" } else { "40001" },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresExpiryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_millis(1)),
        );
        let first = if is_scoped {
            repo.expire_job_scoped(&scoped("job-1", "user"), &event(), OutboxLimits::new(2)?)
                .await?
        } else {
            repo.expire_job(&command("job-1"), &event(), OutboxLimits::new(2)?)
                .await?
        };
        let JobExpiryOutcome::Expired(receipt) = first else {
            panic!("expected expiry")
        };
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        assert_eq!(calls(&f).await?, 2);
        let committed = snapshot(&f).await?;
        assert_eq!(
            repo.expire_job(&command("job-1"), &event(), OutboxLimits::new(2)?)
                .await?,
            JobExpiryOutcome::AlreadyExpired(receipt)
        );
        assert_eq!(snapshot(&f).await?, committed);
        let totals: (i64,i32,i32,i64,i64,i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count, (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit) FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&f.pool).await?;
        assert_eq!(totals, (3, 1, 1, 3, 1, 1));
        let head: Option<i64> = sqlx::query_scalar(
            "SELECT head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
        )
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(head, Some(2));
        let audit: (String, String) = sqlx::query_as("SELECT actor, reason FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(audit, ("operator".into(), "business-deadline".into()));
        let body: Vec<u8> = sqlx::query_scalar("SELECT body FROM scheduler_outbox")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(body, event().body);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiry_retry_failures_and_refusals_preserve_all_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, configured, expected_calls, expected_samples) in [
        ("40001", true, 2, 1),
        ("23505", true, 1, 0),
        ("40P01", false, 1, 0),
    ] {
        let f = retry_fixture().await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repo = if configured {
            PostgresExpiryRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(1)),
            )
        } else {
            PostgresExpiryRepository::new(f.pool.clone())
        };
        let before = snapshot(&f).await?;
        assert_eq!(
            repo.expire_job(&command("job-1"), &event(), OutboxLimits::new(2)?)
                .await,
            Err(ExpiryError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    let f = retry_fixture().await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresExpiryRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let before = snapshot(&f).await?;
    for (id, expected) in [
        ("absent", JobExpiryOutcome::NotFound),
        ("job-2", JobExpiryOutcome::NotDue),
        ("job-leased", JobExpiryOutcome::Leased),
    ] {
        assert_eq!(
            repo.expire_job(&command(id), &event(), OutboxLimits::new(2)?)
                .await?,
            expected
        );
    }
    assert_eq!(
        repo.expire_job_scoped(
            &scoped("job-1", "wrong-user"),
            &event(),
            OutboxLimits::new(2)?
        )
        .await?,
        JobExpiryOutcome::NotFound
    );
    assert_eq!(
        repo.expire_job(&command("job-1"), &event(), OutboxLimits::new(1)?)
            .await,
        Err(ExpiryError::BodyTooLarge)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiry_batches_retry_each_candidate_without_replaying_earlier_commits()
-> Result<(), Box<dyn std::error::Error>> {
    for partition in [false, true] {
        for exhaust in [false, true] {
            let f = retry_fixture().await?;
            // Only the second discovered candidate faults. Sequence counts are
            // nontransactional fixture attempts, independent of durable events.
            let failures = if exhaust { 10 } else { 1 };
            sqlx::raw_sql(&format!("CREATE SEQUENCE outcome_retry_calls; CREATE FUNCTION expiry_batch_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.job_id = 'job-3' AND nextval('outcome_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$; CREATE TRIGGER expiry_batch_fault BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION expiry_batch_fault()")) .execute(&f.pool).await?;
            let samples = Arc::new(Samples::default());
            let repo = PostgresExpiryRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 2, Duration::from_millis(300)),
            );
            let evt = event();
            let limits = OutboxLimits::new(2)?;
            let cmd = PartitionExpiryCommand {
                partition: key(),
                limit: NonZeroU16::new(2).unwrap(),
                actor: command("job-1").actor,
                reason: command("job-1").reason,
            };
            let mut future = if partition {
                repo.expire_partition(&cmd, &evt, limits)
            } else {
                repo.expire_due(NonZeroU16::new(2).unwrap(), &evt, limits)
            };
            tokio::select! { result = &mut future => panic!("unexpected {result:?}"), result = tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified()) => { result?; } }
            let committed_first = snapshot(&f).await?;
            let states: Vec<(String,String)> = sqlx::query_as("SELECT job_id,state FROM scheduler_jobs WHERE job_id IN ('job-1','job-3') ORDER BY job_id").fetch_all(&f.pool).await?;
            assert_eq!(
                states,
                vec![
                    ("job-1".into(), "expired".into()),
                    ("job-3".into(), "retry_wait".into())
                ]
            );
            let result = future.await;
            if exhaust {
                assert_eq!(result, Err(ExpiryError::Unavailable));
                assert_eq!(snapshot(&f).await?, committed_first);
                assert_eq!(calls(&f).await?, 2);
            } else {
                let batch = result?;
                assert_eq!(
                    batch
                        .expired
                        .iter()
                        .map(|j| j.job_id.as_str())
                        .collect::<Vec<_>>(),
                    vec!["job-1", "job-3"]
                );
                assert_eq!(calls(&f).await?, 2);
                let totals: (i64,i64,i64) = sqlx::query_as("SELECT pending_count,(SELECT count(*) FROM scheduler_outbox),(SELECT count(*) FROM scheduler_audit) FROM scheduler_capacity").fetch_one(&f.pool).await?;
                assert_eq!(totals, (2, 2, 2));
                let first_count: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM scheduler_audit WHERE job_id = 'job-1'",
                )
                .fetch_one(&f.pool)
                .await?;
                assert_eq!(first_count, 1);
            }
            assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiry_backoff_drop_and_competing_transitions_revalidate()
-> Result<(), Box<dyn std::error::Error>> {
    for race in ["drop", "expire", "cancel", "not_due", "lease"] {
        let f = retry_fixture().await?;
        inject(&f, "audit", "40P01", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresExpiryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(500)),
        );
        let cmd = scoped("job-1", "user");
        let evt = event();
        let limits = OutboxLimits::new(2)?;
        let mut future = repo.expire_job_scoped(&cmd, &evt, limits);
        tokio::select! { result = &mut future => panic!("unexpected {result:?}"), result = tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified()) => { result?; } }
        let expected = match race {
            "drop" => {
                let before = snapshot(&f).await?;
                drop(future);
                tokio::time::sleep(Duration::from_millis(550)).await;
                assert_eq!(snapshot(&f).await?, before);
                assert_eq!(calls(&f).await?, 1);
                continue;
            }
            "expire" => {
                let JobExpiryOutcome::Expired(receipt) =
                    PostgresExpiryRepository::new(f.pool.clone())
                        .expire_job(&command("job-1"), &evt, limits)
                        .await?
                else {
                    panic!("expected expiry")
                };
                JobExpiryOutcome::AlreadyExpired(receipt)
            }
            "cancel" => {
                let cancel = CancellationCommand {
                    job_id: cmd.scope.job_id.clone(),
                    actor: cmd.actor.clone(),
                    reason: cmd.reason.clone(),
                };
                PostgresCancellationRepository::new(f.pool.clone())
                    .cancel(&cancel, &evt, limits)
                    .await?;
                JobExpiryOutcome::AlreadyTerminal
            }
            "not_due" => {
                // Fixture control changes the observed deadline to exercise a
                // fresh due check; applications cannot extend jobs through this API.
                sqlx::query("UPDATE scheduler_jobs SET expires_at = clock_timestamp() + interval '1 hour' WHERE job_id = 'job-1'").execute(&f.pool).await?;
                JobExpiryOutcome::NotDue
            }
            "lease" => {
                // Install a competing committed claim's durable state. Actual
                // claim authorization/fencing is covered by claim_postgres.
                sqlx::raw_sql("BEGIN; UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker-other', lease_token = 'token-other', claimed_at = clock_timestamp(), lease_expires_at = clock_timestamp() + interval '1 minute', handoff_expires_at = clock_timestamp() + interval '30 seconds' WHERE job_id = 'job-1'; UPDATE scheduler_partitions SET in_flight = in_flight + 1, unstarted = unstarted + 1; COMMIT").execute(&f.pool).await?;
                JobExpiryOutcome::Leased
            }
            _ => unreachable!(),
        };
        let committed = snapshot(&f).await?;
        assert_eq!(future.await?, expected);
        assert_eq!(snapshot(&f).await?, committed);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn expiry_replays_and_refusals_release_lifecycle_locks()
-> Result<(), Box<dyn std::error::Error>> {
    use support::release::{check_lifecycle_locks, gated_pool};
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f).await?;
    let limits = OutboxLimits::new(2)?;
    let repo = PostgresExpiryRepository::new(f.pool.clone());
    let JobExpiryOutcome::Expired(receipt) =
        repo.expire_job(&command("job-1"), &event(), limits).await?
    else {
        panic!("expected expiry")
    };
    let before = snapshot(&f).await?;
    for (id, limit, expected) in [
        (
            "job-1",
            limits,
            Ok(JobExpiryOutcome::AlreadyExpired(receipt)),
        ),
        ("job-leased", limits, Ok(JobExpiryOutcome::Leased)),
        ("job-2", limits, Ok(JobExpiryOutcome::NotDue)),
        (
            "job-3",
            OutboxLimits::new(1)?,
            Err(ExpiryError::BodyTooLarge),
        ),
    ] {
        let (pool, gate) = gated_pool(&f).await?;
        let result = PostgresExpiryRepository::new(pool.clone())
            .expire_job(&command(id), &event(), limit)
            .await;
        check_lifecycle_locks(&f, pool, gate, id).await?;
        assert_eq!(result, expected);
        assert_eq!(snapshot(&f).await?, before);
    }
    Ok(())
}
