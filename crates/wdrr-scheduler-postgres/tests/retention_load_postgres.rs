//! Synthetic off/on comparison. These observations are not production SLOs.
mod support {
    pub mod postgres;
}
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{
    error::Error,
    io,
    num::NonZeroU16,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use support::postgres::PostgresFixture;
use tokio::{
    sync::{Barrier, watch},
    task::JoinSet,
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

type LoadError = Box<dyn Error + Send + Sync>;
type LoadResult<T> = Result<T, LoadError>;

#[derive(Clone, Copy, Debug)]
struct Profile {
    jobs: usize,
    history: usize,
    producers: usize,
    payload: usize,
    batch: u16,
    timeout: Duration,
}
impl Profile {
    fn from_env() -> LoadResult<Self> {
        fn value(name: &str, default: usize, max: usize) -> LoadResult<usize> {
            let value = match std::env::var(name) {
                Ok(s) => s.parse()?,
                Err(std::env::VarError::NotPresent) => default,
                Err(e) => return Err(e.into()),
            };
            if value == 0 || value > max {
                return Err(io::Error::other(format!("{name} must be in 1..={max}")).into());
            }
            Ok(value)
        }
        let p = Self {
            jobs: value("WDRR_RETENTION_LOAD_JOBS", 64, 10_000)?,
            history: value("WDRR_RETENTION_LOAD_HISTORY", 128, 10_000)?,
            producers: value("WDRR_RETENTION_LOAD_PRODUCERS", 2, 16)?,
            payload: value("WDRR_RETENTION_LOAD_PAYLOAD_BYTES", 1024, 65_536)?,
            batch: value("WDRR_RETENTION_LOAD_BATCH", 8, 100)? as u16,
            timeout: Duration::from_secs(
                value("WDRR_RETENTION_LOAD_TIMEOUT_SECONDS", 120, 3600)? as u64
            ),
        };
        if p.producers > p.jobs
            || (p.history + p.jobs + 5) * (2 * p.payload + 32) > 64 * 1024 * 1024
        {
            return Err(io::Error::other(
                "producer count exceeds jobs or synthetic content exceeds 64 MiB",
            )
            .into());
        }
        Ok(p)
    }
}
fn partition() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn job(index: usize, p: Profile, expires_at: SystemTime) -> NewJob {
    NewJob {
        id: JobId::new(format!("load-{index}")).unwrap(),
        partition: partition(),
        effective_user: EffectiveUserId::new(format!("user-{}", index % p.producers)).unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new(format!("request-{index}")).unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: if index.is_multiple_of(2) {
            JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![7; p.payload],
            }
        } else {
            JobPayload::Reference {
                version: NonZeroU16::new(1).unwrap(),
                key: PayloadReferenceId::new(format!("object/{index}")).unwrap(),
            }
        },
        expires_at,
    }
}
fn command(id: JobId) -> CancellationCommand {
    CancellationCommand {
        job_id: id,
        actor: ActorId::new("load-producer").unwrap(),
        reason: ErrorCode::new("load-cancel").unwrap(),
    }
}
fn event(p: Profile) -> CancellationEvent {
    CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![9; p.payload],
    }
}
fn retention(
    class: RetentionClass,
    p: Profile,
    after: Option<RetentionCursor>,
) -> RetentionCommand {
    RetentionCommand {
        class,
        window: RetentionWindow::new(Duration::from_micros(1)).unwrap(),
        limit: RetentionLimit::new(p.batch).unwrap(),
        after,
        actor: ActorId::new("load-maintenance").unwrap(),
        reason: ErrorCode::new("load-retention").unwrap(),
    }
}

#[derive(Default)]
struct Measurements {
    admission: Vec<u128>,
    admission_retry: Vec<u128>,
    cancellation: Vec<u128>,
    publication: Vec<u128>,
    maintenance: Vec<u128>,
    examined: u64,
    scrubbed: u64,
    skipped: u64,
    removed_bytes: u64,
}
impl Measurements {
    fn record_batch(&mut self, elapsed: u128, b: RetentionBatch) {
        self.maintenance.push(elapsed);
        self.examined += u64::from(b.examined);
        self.scrubbed += u64::from(b.scrubbed);
        self.skipped += u64::from(b.skipped);
        self.removed_bytes += b.removed_bytes;
    }
    fn merge(&mut self, other: Self) {
        self.admission.extend(other.admission);
        self.admission_retry.extend(other.admission_retry);
        self.cancellation.extend(other.cancellation);
        self.publication.extend(other.publication);
        self.maintenance.extend(other.maintenance);
        self.examined += other.examined;
        self.scrubbed += other.scrubbed;
        self.skipped += other.skipped;
        self.removed_bytes += other.removed_bytes;
    }
    fn report(&mut self, enabled: bool, phase: &str) {
        for (name, values) in [
            ("admission", &mut self.admission),
            ("admission_retry", &mut self.admission_retry),
            ("cancellation", &mut self.cancellation),
            ("publication", &mut self.publication),
            ("maintenance", &mut self.maintenance),
        ] {
            if values.is_empty() {
                continue;
            }
            values.sort_unstable();
            let percentile = |percent: usize| values[(values.len() * percent).div_ceil(100) - 1];
            println!(
                "retention_load enabled={enabled} phase={phase} operation={name} samples={} p50_us={} p95_us={} p99_us={} max_us={}",
                values.len(),
                percentile(50),
                percentile(95),
                percentile(99),
                values.last().unwrap()
            );
        }
        println!(
            "retention_load enabled={enabled} phase={phase} examined={} scrubbed={} skipped={} removed_bytes={}",
            self.examined, self.scrubbed, self.skipped, self.removed_bytes
        );
    }
}

async fn seed(pool: &PgPool, p: Profile) -> LoadResult<()> {
    sqlx::query("INSERT INTO scheduler_capacity(max_pending) VALUES ($1)")
        .bind((p.jobs + 10) as i64)
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES ('sample','tenant','provider',1,'provider',1,1,1,1,1,$1,$2,$2,1,4,2)")
        .bind(p.payload as i64).bind((p.jobs+10) as i64).execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence) VALUES ('sample','tenant','provider','history',1,$1)")
        .bind((p.history+1) as i64).execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,transition_version,admitted_at,ready_at,expires_at) SELECT 'history-'||n,'sample','tenant','provider','history',n,'history-request',1,'inline',1,$2,'expired',1,clock_timestamp()-interval '3 days',clock_timestamp()-interval '3 days',clock_timestamp()-interval '2 days' FROM generate_series(1,$1::bigint) n")
        .bind(p.history as i64).bind(vec![7u8;p.payload]).execute(pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET terminal_at=clock_timestamp()-interval '1 day' WHERE effective_user='history'").execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body,created_at,published_at) SELECT job_id,job_id,1,'job.expired',1,$1,terminal_at+interval '1 second',terminal_at+interval '2 seconds' FROM scheduler_jobs WHERE effective_user='history'")
        .bind(vec![9u8;p.payload]).execute(pool).await?;
    // Use real admission and terminal transitions for sentinels; SQL only models
    // paused publication and a valid unstarted lease, outside measured workload.
    let admission = PostgresAdmissionRepository::new(pool.clone());
    let cancellation = PostgresCancellationRepository::new(pool.clone());
    for (index, id) in [
        "protected-pending",
        "protected-retry",
        "protected-lease",
        "blocked-delivery",
        "live-published-claim",
    ]
    .into_iter()
    .enumerate()
    {
        let mut input = job(index, p, SystemTime::now() + Duration::from_secs(7200));
        input.id = JobId::new(id)?;
        input.effective_user = EffectiveUserId::new(id)?;
        assert_eq!(admission.admit(&input).await?, AdmissionOutcome::Accepted);
        if index >= 3 {
            assert!(matches!(
                cancellation
                    .cancel(
                        &command(input.id.clone()),
                        &event(p),
                        OutboxLimits::new(p.payload)?
                    )
                    .await?,
                CancellationOutcome::Cancelled { .. }
            ));
        }
    }
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait',previous_attempts=1,transition_version=2,ready_at=clock_timestamp()+interval '1 hour' WHERE job_id='protected-retry'").execute(pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET state='leased',transition_version=1,start_budget_us=1000000,claim_rate_scope='provider',claim_rate_policy_version=1,max_lease_expires_at=clock_timestamp()+interval '3 hours',lease_owner='load-worker',lease_token='load-token',claimed_at=clock_timestamp(),lease_expires_at=clock_timestamp()+interval '2 hours',handoff_expires_at=clock_timestamp()+interval '1 hour' WHERE job_id='protected-lease'").execute(pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET in_flight=1,unstarted=1")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()+interval '2 hours',published_at=CASE WHEN job_id='live-published-claim' THEN clock_timestamp() END WHERE job_id IN ('blocked-delivery','live-published-claim')").execute(pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET deficit=1,visit_funded=true WHERE effective_user IN ('protected-pending','protected-retry','protected-lease')").execute(pool).await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET provider_next_slot_at=clock_timestamp()+interval '1 hour'",
    )
    .execute(pool)
    .await?;
    sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES ('provider','sample','tenant','provider','protected-pending',1,clock_timestamp()+interval '1 hour')").execute(pool).await?;
    Ok(())
}

struct Publisher {
    bytes: usize,
}
impl OutboxPublisher for Publisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.body, vec![9; self.bytes]);
            Ok(())
        })
    }
}
enum Completed {
    Producer(Measurements),
    Publisher(Measurements),
    Maintenance(Measurements),
}
async fn foreground_and_maintenance(
    pool: &PgPool,
    maintenance_pool: &PgPool,
    p: Profile,
    enabled: bool,
    expiry: SystemTime,
) -> LoadResult<Measurements> {
    let barrier = Arc::new(Barrier::new(p.producers + 3));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let mut tasks = JoinSet::<LoadResult<Completed>>::new();
    for lane in 0..p.producers {
        let pool = pool.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let admission = PostgresAdmissionRepository::new(pool.clone());
            let cancellation = PostgresCancellationRepository::new(pool);
            let mut m = Measurements::default();
            barrier.wait().await;
            for index in (lane..p.jobs).step_by(p.producers) {
                let input = job(index, p, expiry);
                let started = Instant::now();
                assert_eq!(admission.admit(&input).await?, AdmissionOutcome::Accepted);
                m.admission.push(started.elapsed().as_micros());
                let started = Instant::now();
                assert!(matches!(
                    cancellation
                        .cancel(
                            &command(input.id.clone()),
                            &event(p),
                            OutboxLimits::new(p.payload)?
                        )
                        .await?,
                    CancellationOutcome::Cancelled { .. }
                ));
                m.cancellation.push(started.elapsed().as_micros());
                let started = Instant::now();
                assert_eq!(
                    admission.admit(&input).await?,
                    AdmissionOutcome::AlreadyPresent
                );
                m.admission_retry.push(started.elapsed().as_micros());
            }
            Ok(Completed::Producer(m))
        });
    }
    let publish_barrier = barrier.clone();
    let publish_pool = pool.clone();
    tasks.spawn(async move {
        let dispatcher = PostgresOutboxDispatcher::new(publish_pool);
        let publisher = Publisher { bytes: p.payload };
        let mut m = Measurements::default();
        publish_barrier.wait().await;
        while m.publication.len() < p.jobs {
            let started = Instant::now();
            match dispatcher
                .dispatch_one(&publisher, Duration::from_secs(30))
                .await?
            {
                OutboxDispatchOutcome::Published { .. } => {
                    m.publication.push(started.elapsed().as_micros())
                }
                OutboxDispatchOutcome::Idle => tokio::time::sleep(Duration::from_millis(1)).await,
                other => {
                    return Err(io::Error::other(format!(
                        "unexpected synthetic publication result: {other:?}"
                    ))
                    .into());
                }
            }
        }
        Ok(Completed::Publisher(m))
    });
    let maintenance_barrier = barrier.clone();
    let maintenance_pool = maintenance_pool.clone();
    tasks.spawn(async move {
        let repository=PostgresRetentionRepository::new(maintenance_pool);
        let mut m=Measurements::default();let mut cursors=[None,None];let mut next=0;
        maintenance_barrier.wait().await;
        if enabled {
            loop {
                if *stop_rx.borrow() {break;}
                let index=next;next=1-next;
                let class=if index==0 {RetentionClass::TerminalJobPayload} else {RetentionClass::PublishedOutboxBody};
                let started=Instant::now();let batch=repository.scrub(&retention(class,p,cursors[index].take())).await?;
                assert!(batch.examined<=p.batch);assert_eq!(batch.examined,batch.scrubbed+batch.skipped);
                cursors[index]=batch.next.clone();m.record_batch(started.elapsed().as_micros(),batch);
                tokio::select! {_=tokio::time::sleep(Duration::from_millis(1))=>{},_ = stop_rx.changed()=>{}}
            }
        }
        Ok(Completed::Maintenance(m))
    });
    barrier.wait().await;
    let mut result = Measurements::default();
    let mut producers = 0;
    let mut publisher = false;
    while let Some(task) = tasks.join_next().await {
        match task?? {
            Completed::Producer(m) => {
                producers += 1;
                result.merge(m);
            }
            Completed::Publisher(m) => {
                publisher = true;
                result.merge(m);
            }
            Completed::Maintenance(m) => {
                if enabled {
                    assert!(!m.maintenance.is_empty());
                }
                result.merge(m);
            }
        }
        if producers == p.producers && publisher {
            stop_tx.send_replace(true);
        }
    }
    assert_eq!(result.admission.len(), p.jobs);
    assert_eq!(result.admission_retry.len(), p.jobs);
    assert_eq!(result.cancellation.len(), p.jobs);
    assert_eq!(result.publication.len(), p.jobs);
    Ok(result)
}

async fn drain(pool: &PgPool, p: Profile) -> LoadResult<Measurements> {
    let repository = PostgresRetentionRepository::new(pool.clone());
    let mut m = Measurements::default();
    for class in [
        RetentionClass::TerminalJobPayload,
        RetentionClass::PublishedOutboxBody,
    ] {
        let mut after = None;
        // Foreground has stopped, so one complete fresh sweep must converge.
        let maximum = (p.history + p.jobs + 5).div_ceil(usize::from(p.batch)) + 1;
        for pass in 0..maximum {
            let started = Instant::now();
            let batch = repository.scrub(&retention(class, p, after)).await?;
            assert!(batch.examined <= p.batch);
            after = batch.next.clone();
            m.record_batch(started.elapsed().as_micros(), batch);
            if after.is_none() {
                break;
            }
            assert!(
                pass + 1 < maximum,
                "cleanup sweep failed to terminate within candidate bound"
            );
        }
    }
    Ok(m)
}

async fn verify(pool: &PgPool, p: Profile, enabled: bool, expiry: SystemTime) -> LoadResult<()> {
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs")
        .fetch_one(pool)
        .await?;
    assert_eq!(count, (p.history + p.jobs + 5) as i64);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(pool)
        .await?;
    assert_eq!(count, (p.history + p.jobs + 2) as i64);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE job_id LIKE 'load-%' AND state='cancelled'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(count, p.jobs as i64);
    let capacity: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(pool)
        .await?;
    assert_eq!(capacity, 3);
    let counters: (i64, i32, i32) =
        sqlx::query_as("SELECT pending_count,in_flight,unstarted FROM scheduler_partitions")
            .fetch_one(pool)
            .await?;
    assert_eq!(counters, (3, 1, 1));
    let drift:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_user_queues q WHERE pending_count<>(SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider,j.effective_user)=(q.namespace,q.tenant,q.provider,q.effective_user) AND state IN ('pending','leased','retry_wait')) OR head_sequence IS DISTINCT FROM (SELECT min(user_sequence) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider,j.effective_user)=(q.namespace,q.tenant,q.provider,q.effective_user) AND state IN ('pending','leased','retry_wait'))").fetch_one(pool).await?;
    assert_eq!(drift, 0);
    let protected:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE job_id IN ('protected-pending','protected-retry','protected-lease','blocked-delivery') AND payload_scrubbed_at IS NULL AND (payload_bytes IS NOT NULL OR payload_reference IS NOT NULL)").fetch_one(pool).await?;
    assert_eq!(protected, 4);
    let protected:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id IN ('blocked-delivery','live-published-claim') AND body_scrubbed_at IS NULL AND octet_length(body)=$1").bind(p.payload as i32).fetch_one(pool).await?;
    assert_eq!(protected, 2);
    let unpublished: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE published_at IS NULL")
            .fetch_one(pool)
            .await?;
    assert_eq!(unpublished, 1);
    let jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE payload_scrubbed_at IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    let bodies: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_outbox WHERE body_scrubbed_at IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(
        jobs,
        if enabled {
            (p.history + p.jobs + 1) as i64
        } else {
            0
        }
    );
    assert_eq!(
        bodies,
        if enabled {
            (p.history + p.jobs) as i64
        } else {
            0
        }
    );
    let audits:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action IN ('job-payload-scrubbed','outbox-body-scrubbed')").fetch_one(pool).await?;
    assert_eq!(audits, jobs + bodies);
    let duplicates:i64=sqlx::query_scalar("SELECT count(*) FROM (SELECT job_id,action,retention_delivery_id FROM scheduler_audit WHERE action IN ('job-payload-scrubbed','outbox-body-scrubbed') GROUP BY job_id,action,retention_delivery_id HAVING count(*)<>1) duplicates").fetch_one(pool).await?;
    assert_eq!(duplicates, 0);
    // Validate every retained immutable input and every cancellation's stable
    // delivery identity after cleanup, not merely an aggregate row count.
    let admission = PostgresAdmissionRepository::new(pool.clone());
    let cancellation = PostgresCancellationRepository::new(pool.clone());
    let all_audits_before: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(pool)
        .await?;
    let before: Vec<(String, i64)> = sqlx::query_as(
        "SELECT effective_user,next_sequence FROM scheduler_user_queues ORDER BY effective_user",
    )
    .fetch_all(pool)
    .await?;
    for index in 0..p.jobs {
        let mut input = job(index, p, expiry);
        assert_eq!(
            admission.admit(&input).await?,
            AdmissionOutcome::AlreadyPresent
        );
        let result = cancellation
            .cancel(
                &command(input.id.clone()),
                &event(p),
                OutboxLimits::new(p.payload)?,
            )
            .await?;
        let CancellationOutcome::AlreadyCancelled {
            delivery_id,
            transition_version,
        } = result
        else {
            panic!("stable terminal result required");
        };
        let exists:bool=sqlx::query_scalar("SELECT EXISTS (SELECT FROM scheduler_outbox WHERE job_id=$1 AND delivery_id=$2 AND transition_version=$3 AND published_at IS NOT NULL)")
            .bind(input.id.as_str()).bind(delivery_id.as_str()).bind(transition_version.get() as i64).fetch_one(pool).await?;
        assert!(exists);
        input.application_reference = ApplicationReferenceId::new("conflicting-request")?;
        assert_eq!(
            admission.admit(&input).await,
            Err(AdmissionError::ConflictingJobId)
        );
    }
    let after: Vec<(String, i64)> = sqlx::query_as(
        "SELECT effective_user,next_sequence FROM scheduler_user_queues ORDER BY effective_user",
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(before, after);
    let after_audits:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action IN ('job-payload-scrubbed','outbox-body-scrubbed')").fetch_one(pool).await?;
    assert_eq!(after_audits, audits);
    let all_audits_after: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(pool)
        .await?;
    assert_eq!(all_audits_before, all_audits_after);
    Ok(())
}

// Compare complete protected records and rate/policy state before and after the
// workload. New queues are checked separately against authoritative active jobs.
async fn protected_state(pool: &PgPool) -> LoadResult<String> {
    Ok(sqlx::query_scalar(
        r#"
        SELECT jsonb_build_object(
            'capacity', (SELECT to_jsonb(c) FROM scheduler_capacity c),
            'partition', (SELECT to_jsonb(p) FROM scheduler_partitions p),
            'rates', (SELECT jsonb_agg(to_jsonb(r) ORDER BY effective_user)
                FROM scheduler_user_rates r),
            'queues', (SELECT jsonb_agg(to_jsonb(q) ORDER BY effective_user)
                FROM scheduler_user_queues q WHERE effective_user LIKE 'protected-%'),
            'jobs', (SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id)
                FROM scheduler_jobs j WHERE job_id LIKE 'protected-%' OR job_id='blocked-delivery'),
            'deliveries', (SELECT jsonb_agg(to_jsonb(o) ORDER BY delivery_id)
                FROM scheduler_outbox o WHERE job_id IN ('blocked-delivery','live-published-claim'))
        )::text
    "#,
    )
    .fetch_one(pool)
    .await?)
}

async fn content_bytes(pool: &PgPool) -> LoadResult<i64> {
    Ok(sqlx::query_scalar("SELECT (SELECT COALESCE(sum(COALESCE(octet_length(payload_bytes),octet_length(payload_reference))),0)::bigint FROM scheduler_jobs)+(SELECT COALESCE(sum(octet_length(body)),0)::bigint FROM scheduler_outbox)").fetch_one(pool).await?)
}
async fn relation_bytes(pool: &PgPool) -> LoadResult<i64> {
    Ok(sqlx::query_scalar("SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class WHERE relnamespace=current_schema()::regnamespace AND relname LIKE 'scheduler_%' AND relkind='r'").fetch_one(pool).await?)
}
async fn run_profile(p: Profile, enabled: bool) -> Result<(), Box<dyn Error>> {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool, p).await.map_err(|e| e as Box<dyn Error>)?;
    let maintenance_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let run = async {
        let version: String = sqlx::query_scalar("SHOW server_version")
            .fetch_one(pool)
            .await?;
        let protected_before = protected_state(pool).await?;
        let content_before = content_bytes(pool).await?;
        let relation_before = relation_bytes(pool).await?;
        let wal_start: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
            .fetch_one(pool)
            .await?;
        let expiry = SystemTime::now() + Duration::from_secs(7200);
        let started = Instant::now();
        let mut concurrent =
            foreground_and_maintenance(pool, &maintenance_pool, p, enabled, expiry).await?;
        let foreground_us = started.elapsed().as_micros();
        concurrent.report(enabled, "concurrent");
        let mut cleanup = if enabled {
            drain(&maintenance_pool, p).await?
        } else {
            Measurements::default()
        };
        cleanup.report(enabled, "drain");
        let wal_bytes: i64 =
            sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),$1::pg_lsn)::bigint")
                .bind(wal_start)
                .fetch_one(pool)
                .await?;
        let content_after = content_bytes(pool).await?;
        let relation_after = relation_bytes(pool).await?;
        // Check accounting independently of the maintenance reports.
        let added_content = (0..p.jobs)
            .map(|i| {
                let job_bytes = if i.is_multiple_of(2) {
                    p.payload
                } else {
                    format!("object/{i}").len()
                };
                job_bytes + p.payload
            })
            .sum::<usize>() as i64;
        assert_eq!(
            content_before + added_content - content_after,
            (concurrent.removed_bytes + cleanup.removed_bytes) as i64
        );
        assert_eq!(
            protected_before,
            protected_state(pool).await?,
            "protected lifecycle, credit, rate or policy state changed"
        );
        let audits:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action IN ('job-payload-scrubbed','outbox-body-scrubbed')").fetch_one(pool).await?;
        assert_eq!(audits as u64, concurrent.scrubbed + cleanup.scrubbed);
        verify(pool, p, enabled, expiry).await?;
        assert_eq!(
            protected_before,
            protected_state(pool).await?,
            "idempotent replay changed protected state"
        );
        println!(
            "retention_load enabled={enabled} postgres={version:?} jobs={} history={} producers={} payload_bytes={} batch={} writer_pool_max=4 maintenance_pool_max=2 foreground_us={foreground_us} cluster_wal_bytes={wal_bytes} content_before_bytes={content_before} content_after_bytes={content_after} relations_before_bytes={relation_before} relations_after_bytes={relation_after}",
            p.jobs, p.history, p.producers, p.payload, p.batch
        );
        Ok::<(), LoadError>(())
    };
    let result = tokio::time::timeout(p.timeout, run).await?;
    maintenance_pool.close().await;
    result.map_err(|e| e as Box<dyn Error>)
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL; synthetic comparison, not a production load gate"]
async fn concurrent_retention_preserves_work_and_reports_off_on_comparison()
-> Result<(), Box<dyn Error>> {
    let p = Profile::from_env().map_err(|e| e as Box<dyn Error>)?;
    // Each profile gets its own fresh fixture. An external database must be empty
    // for each profile; reject that mode rather than deleting user data to reset it.
    if std::env::var_os("WDRR_TEST_DATABASE_URL").is_some() {
        return Err(io::Error::other(
            "off/on comparison requires independent fresh containers; unset WDRR_TEST_DATABASE_URL",
        )
        .into());
    }
    run_profile(p, false).await?;
    run_profile(p, true).await?;
    Ok(())
}
