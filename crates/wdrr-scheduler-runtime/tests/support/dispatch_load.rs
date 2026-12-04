use super::validation::{Harness, Result, key, user};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{
    collections::{HashMap, HashSet},
    io,
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    sync::{Barrier, Semaphore, watch},
    task::JoinSet,
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::{
    ClaimExecutionOutcome, ClaimWorker, DispatchOutcome, WorkerDecisions,
};

type TaskResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub fn erase_error(error: Box<dyn std::error::Error + Send + Sync>) -> Box<dyn std::error::Error> {
    error
}
const MIN_REGISTERED: usize = 32;
const MAX_REGISTERED: usize = 2048;
const SAMPLE_CAP: usize = 100_000;

#[derive(Clone, Copy, Debug)]
pub struct Profile {
    registered: usize,
    jobs_per_producer: usize,
    producers: usize,
    workers: usize,
    pool: u32,
    handler_ms: u64,
    pace_ms: u64,
    pub timeout: Duration,
    pub trials: usize,
}
impl Profile {
    fn value(value: &str, minimum: usize, maximum: usize) -> TaskResult<usize> {
        let value = value.parse::<usize>()?;
        if !(minimum..=maximum).contains(&value) {
            return Err(
                io::Error::other(format!("load value must be in {minimum}..={maximum}")).into(),
            );
        }
        Ok(value)
    }
    pub fn from_env() -> TaskResult<Self> {
        fn read(name: &str, default: usize, min: usize, max: usize) -> TaskResult<usize> {
            match std::env::var(name) {
                Ok(value) => Profile::value(&value, min, max),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(e) => Err(e.into()),
            }
        }
        Ok(Self {
            registered: read(
                "WDRR_DISPATCH_LOAD_REGISTERED",
                128,
                MIN_REGISTERED,
                MAX_REGISTERED,
            )?,
            trials: read("WDRR_DISPATCH_LOAD_TRIALS", 2, 1, 4)?,
            jobs_per_producer: read("WDRR_DISPATCH_LOAD_JOBS_PER_PRODUCER", 128, 8, 512)?,
            producers: read("WDRR_DISPATCH_LOAD_PRODUCERS", 2, 1, 4)?,
            workers: read("WDRR_DISPATCH_LOAD_WORKERS", 4, 2, 8)?,
            pool: read("WDRR_DISPATCH_LOAD_POOL", 4, 1, 8)? as u32,
            handler_ms: read("WDRR_DISPATCH_LOAD_HANDLER_MS", 25, 1, 100)? as u64,
            pace_ms: read("WDRR_DISPATCH_LOAD_PACE_MS", 1, 0, 100)? as u64,
            timeout: Duration::from_secs(
                read("WDRR_DISPATCH_LOAD_TIMEOUT_SECONDS", 120, 1, 600)? as u64
            ),
        })
    }
    fn jobs(self) -> usize {
        self.producers * self.jobs_per_producer
    }
}

fn input(
    partition: &PartitionKey,
    producer: usize,
    step: usize,
    producers: usize,
    queues: usize,
    expires_at: SystemTime,
) -> NewJob {
    // Each FIFO belongs to one producer; arrival order across users is free.
    let lane = producer + (step % queues) * producers;
    let ordinal = step / queues;
    NewJob {
        id: JobId::new(format!("{}-load-{lane}-{ordinal}", partition.provider)).unwrap(),
        partition: partition.clone(),
        effective_user: user(lane),
        original_user: None,
        application_reference: ApplicationReferenceId::new("synthetic-load").unwrap(),
        cost: JobCost::new(1 + (ordinal % 4) as u32).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: (ordinal as u64).to_le_bytes().to_vec(),
        },
        expires_at,
    }
}

pub fn trial_order(trial: usize) -> [bool; 2] {
    if trial.is_multiple_of(2) {
        [false, true]
    } else {
        [true, false]
    }
}

pub fn validate_trial_schedule() {
    for invalid in ["0", "5", "bad"] {
        assert!(Profile::value(invalid, 1, 4).is_err());
    }
    for trials in 1..=4 {
        assert_eq!(Profile::value(&trials.to_string(), 1, 4).unwrap(), trials);
        let orders: Vec<_> = (0..trials).map(trial_order).collect();
        for (index, order) in orders.iter().enumerate() {
            assert_ne!(order[0], order[1]);
            if index > 0 {
                assert_ne!(order, &orders[index - 1]);
            }
        }
        assert_eq!(orders[0], [false, true]);
    }
}

pub fn validate_inputs() {
    for invalid in ["0", "31", "2049", "bad"] {
        assert!(Profile::value(invalid, MIN_REGISTERED, MAX_REGISTERED).is_err());
    }
    for valid in ["32", "128", "1024", "2048"] {
        assert!(Profile::value(valid, MIN_REGISTERED, MAX_REGISTERED).is_ok());
    }
    for value in ["0", "513", "bad"] {
        assert!(Profile::value(value, 8, 512).is_err());
    }
    for value in ["8", "128", "512"] {
        assert!(Profile::value(value, 8, 512).is_ok());
    }
    for queues in [1, 8] {
        let mut previous = HashMap::new();
        let mut ids = HashSet::new();
        for producer in 0..4 {
            for step in 0..128 {
                let job = input(
                    &key("inputs"),
                    producer,
                    step,
                    4,
                    queues,
                    SystemTime::UNIX_EPOCH,
                );
                let JobPayload::Inline { bytes, .. } = job.payload else {
                    unreachable!()
                };
                let ordinal = u64::from_le_bytes(bytes.try_into().unwrap());
                let expected = previous.entry(job.effective_user).or_insert(0);
                assert_eq!(ordinal, *expected);
                *expected += 1;
                assert!(ids.insert(job.id));
                assert!((1..=4).contains(&job.cost.get()));
            }
        }
        assert_eq!(previous.len(), queues * 4);
        assert!(
            previous.len() <= MIN_REGISTERED,
            "supported active users must fit"
        );
    }
}

fn distribution(context: &str, name: &str, values: &mut [u128]) {
    assert!(!values.is_empty(), "required observation {name}");
    values.sort_unstable();
    let percentile = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    println!(
        "dispatch_load {context} operation={name} samples={} p50_us={} p95_us={} p99_us={} max_us={}",
        values.len(),
        percentile(50),
        percentile(95),
        percentile(99),
        values.last().unwrap()
    );
}

#[derive(Default)]
struct Activity {
    active: HashSet<EffectiveUserId>,
    next: HashMap<EffectiveUserId, u64>,
    maximum: usize,
    during_production: usize,
}
struct Guard {
    state: Arc<Mutex<Activity>>,
    user: EffectiveUserId,
}
impl Drop for Guard {
    fn drop(&mut self) {
        assert!(self.state.lock().unwrap().active.remove(&self.user));
    }
}
struct Handler {
    first_entry: watch::Sender<bool>,
    state: Arc<Mutex<Activity>>,
    producers: Arc<AtomicUsize>,
    delay: Duration,
    capacity: usize,
}
impl JobHandler for Handler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            let job = &attempt.claim().job;
            let JobPayload::Inline { bytes, .. } = &job.payload else {
                panic!("inline fixture")
            };
            let ordinal = u64::from_le_bytes(bytes.as_slice().try_into().unwrap());
            {
                let mut state = self.state.lock().unwrap();
                assert!(
                    state.active.insert(job.effective_user.clone()),
                    "one handler per FIFO"
                );
                assert!(state.active.len() <= self.capacity);
                let next = state.next.entry(job.effective_user.clone()).or_default();
                assert_eq!(*next, ordinal, "handler FIFO entry");
                *next += 1;
                state.maximum = state.maximum.max(state.active.len());
                if self.producers.load(Ordering::SeqCst) > 0 {
                    state.during_production += 1;
                }
            }
            self.first_entry.send_replace(true);
            assert_eq!(attempt.attempt_number().get(), 1);
            let _guard = Guard {
                state: self.state.clone(),
                user: job.effective_user.clone(),
            };
            tokio::time::sleep(self.delay).await;
            HandlerOutcome::Succeeded
        })
    }
}
struct Decisions;
impl WorkerDecisions for Decisions {
    fn success_event(&self, _: &StartedAttempt) -> std::result::Result<CompletionEvent, ErrorCode> {
        Ok(CompletionEvent {
            event_type: EventType::new("job.succeeded").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![1],
        })
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<CompletionEvent, ErrorCode> {
        Err(ErrorCode::new("unexpected-load-failure").unwrap())
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<CompletionEvent, ErrorCode> {
        Err(ErrorCode::new("unexpected-load-cancellation").unwrap())
    }
    fn retry_delay(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<Duration, ErrorCode> {
        Err(ErrorCode::new("unexpected-load-retry").unwrap())
    }
}

#[derive(Default)]
struct Observations {
    samples: usize,
    max_busy: u32,
    zero_idle: usize,
    lock_rows: i64,
    max_waiters: i64,
    max_wait_age_us: i64,
    query_us: Vec<u128>,
}
async fn observe(
    writer: PgPool,
    observer: PgPool,
    capacity: i32,
    mut stop: watch::Receiver<bool>,
) -> TaskResult<Observations> {
    let mut result = Observations::default();
    loop {
        if result.samples >= SAMPLE_CAP {
            return Err(io::Error::other("observer sample cap exceeded").into());
        }
        let size = writer.size();
        let idle = writer.num_idle() as u32;
        result.max_busy = result.max_busy.max(size.saturating_sub(idle));
        result.zero_idle += usize::from(idle == 0);
        let start = Instant::now();
        // All invariant subqueries see one committed statement snapshot.
        let (bad_partitions, bad_queues, bad_global, waiters, age): (i64, i64, bool, i64, i64) = sqlx::query_as(
            "SELECT
            (SELECT count(*) FROM scheduler_partitions p WHERE
                p.pending_count <> (SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider)=(p.namespace,p.tenant,p.provider) AND j.state IN ('pending','leased','retry_wait')) OR
                p.in_flight <> (SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider)=(p.namespace,p.tenant,p.provider) AND j.state='leased') OR
                p.unstarted <> (SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider)=(p.namespace,p.tenant,p.provider) AND j.state='leased' AND j.attempt_started_at IS NULL) OR p.in_flight>$1),
            (SELECT count(*) FROM scheduler_user_queues q WHERE
                q.pending_count <> (SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider,j.effective_user)=(q.namespace,q.tenant,q.provider,q.effective_user) AND j.state IN ('pending','leased','retry_wait')) OR
                q.head_sequence IS DISTINCT FROM (SELECT min(j.user_sequence) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider,j.effective_user)=(q.namespace,q.tenant,q.provider,q.effective_user) AND j.state IN ('pending','leased','retry_wait')) OR
                (SELECT count(*) FROM scheduler_jobs j WHERE (j.namespace,j.tenant,j.provider,j.effective_user)=(q.namespace,q.tenant,q.provider,q.effective_user) AND j.state='leased')>1),
            (SELECT pending_count <> (SELECT count(*) FROM scheduler_jobs WHERE state IN ('pending','leased','retry_wait')) FROM scheduler_capacity),
            (SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE NOT l.granted AND l.waitstart IS NOT NULL AND a.application_name='dispatch_load_writer' AND a.datid=(SELECT oid FROM pg_database WHERE datname=current_database())),
            (SELECT COALESCE(max(GREATEST(0,extract(epoch FROM statement_timestamp()-l.waitstart)*1000000)),0)::bigint FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE NOT l.granted AND l.waitstart IS NOT NULL AND a.application_name='dispatch_load_writer' AND a.datid=(SELECT oid FROM pg_database WHERE datname=current_database()))"
        ).bind(capacity).fetch_one(&observer).await?;
        result.query_us.push(start.elapsed().as_micros());
        assert_eq!((bad_partitions, bad_queues, bad_global), (0, 0, false));
        result.samples += 1;
        result.lock_rows += waiters;
        result.max_waiters = result.max_waiters.max(waiters);
        result.max_wait_age_us = result.max_wait_age_us.max(age);
        if *stop.borrow() {
            return Ok(result);
        }
        tokio::select! { _ = tokio::time::sleep(Duration::from_millis(5)) => {}, _ = stop.changed() => {} }
    }
}

async fn inactive_snapshot(pool: &PgPool, active_users: usize) -> Result<Vec<String>> {
    let active: Vec<_> = (0..active_users)
        .map(|lane| user(lane).to_string())
        .collect();
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(q)::text FROM scheduler_user_queues q WHERE effective_user <> ALL($1) ORDER BY effective_user",
    ).bind(&active).fetch_all(pool).await?)
}

pub async fn run(p: Profile, dense: bool, trial: usize, position: usize) -> Result<()> {
    let setup_started = Instant::now();
    let h = Harness::new().await?;
    let label = if dense { "dense" } else { "sparse" };
    let context = format!(
        "trial={trial} position={position} profile={label} registered={}",
        p.registered
    );
    let queues = if dense { 8 } else { 1 };
    let partition = key(label);
    let owner = CoordinatorId::new("load-owner")?;
    h.provision(&partition, p.workers as u32, "provider", 1, 1)
        .await?;
    // Create registered but empty queues through ordinary durable transitions.
    for lane in 0..p.registered {
        h.admit_queue(&partition, lane, 1 + (lane % 3) as u32, &[1])
            .await?;
    }
    let setup = h.dispatch(&partition, &owner, 4, p.workers as u32);
    for _ in 0..p.registered {
        let claim = h.next(&setup).await?;
        h.complete(&*h.started(&claim).await?).await?;
    }
    h.counters(&partition).await?;
    let inactive_before = inactive_snapshot(&h.pool, queues * p.producers).await?;
    assert_eq!(inactive_before.len(), p.registered - queues * p.producers);
    let setup_elapsed = setup_started.elapsed();
    let pool = PgPoolOptions::new()
        .max_connections(p.pool)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("dispatch_load_writer"),
        )
        .await?;
    let observer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("dispatch_load_observer"),
        )
        .await?;
    let coordinator = PostgresCoordinatorRepository::new(pool.clone());
    let ring = PostgresRingPreparationRepository::new(pool.clone());
    let claims = PostgresClaimRepository::new(pool.clone());
    let timing = ExecutionTiming::new(
        Duration::from_secs(30),
        Duration::from_secs(60),
        Duration::from_secs(120),
    )?;
    let mut dispatch = h.dispatch(&partition, &owner, 4, p.workers as u32);
    dispatch.coordinator = &coordinator;
    dispatch.ring = &ring;
    dispatch.claim = &claims;
    dispatch.timing = timing;
    dispatch.handoff = HandoffLimits::new(
        p.workers as u32,
        Duration::from_secs(5),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), p.workers as u32)?,
        timing,
    )?;
    let remaining = Arc::new(AtomicUsize::new(p.producers));
    let barrier = Arc::new(Barrier::new(p.producers + 1));
    let mut producers = JoinSet::new();
    let (first_entry, first_rx) = watch::channel(false);
    let windows: Arc<Vec<_>> = Arc::new(
        (0..p.producers)
            .map(|_| Arc::new(Semaphore::new(8)))
            .collect(),
    );
    let expires = SystemTime::now() + Duration::from_secs(7200);
    for producer in 0..p.producers {
        let repository = PostgresAdmissionRepository::new(pool.clone());
        let (partition, barrier, remaining) =
            (partition.clone(), barrier.clone(), remaining.clone());
        let mut first_rx = first_rx.clone();
        let window = windows[producer].clone();
        producers.spawn(async move {
            let mut samples = vec![];
            barrier.wait().await;
            for step in 0..p.jobs_per_producer {
                window.acquire().await?.forget();
                let job = input(&partition, producer, step, p.producers, queues, expires);
                let start = Instant::now();
                assert_eq!(repository.admit(&job).await?, AdmissionOutcome::Accepted);
                samples.push(start.elapsed().as_micros());
                if step == 0 {
                    first_rx.wait_for(|entered| *entered).await?;
                }
                tokio::time::sleep(Duration::from_millis(p.pace_ms)).await;
            }
            remaining.fetch_sub(1, Ordering::SeqCst);
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(samples)
        });
    }
    let activity = Arc::new(Mutex::new(Activity::default()));
    let handler = Arc::new(Handler {
        first_entry,
        state: activity.clone(),
        producers: remaining.clone(),
        delay: Duration::from_millis(p.handler_ms),
        capacity: p.workers,
    });
    let mut workers: JoinSet<TaskResult<u128>> = JoinSet::new();
    let mut monitors = JoinSet::new();
    let (stop, rx) = watch::channel(false);
    monitors.spawn(observe(
        pool.clone(),
        observer.clone(),
        p.workers as i32,
        rx,
    ));
    let mut admissions = vec![];
    let mut dispatch_times = vec![];
    let mut executions = vec![];
    let mut continuations = 0;
    let mut unavailable = 0;
    let started = Instant::now();
    barrier.wait().await;
    while executions.len() < p.jobs() {
        while let Some(result) = producers.try_join_next() {
            admissions.extend(result?.map_err(erase_error)?);
        }
        while let Some(result) = workers.try_join_next() {
            executions.push(result?.map_err(erase_error)?);
        }
        if let Some(result) = monitors.try_join_next() {
            result?.map_err(erase_error)?;
            panic!("monitor stopped before workload");
        }
        if executions.len() == p.jobs() {
            break;
        }
        if workers.len() >= p.workers {
            executions.push(
                workers
                    .join_next()
                    .await
                    .expect("active worker")?
                    .map_err(erase_error)?,
            );
            continue;
        }
        if dispatch_times.len() >= SAMPLE_CAP {
            return Err(io::Error::other("dispatch sample cap exceeded").into());
        }
        let start = Instant::now();
        let outcome = dispatch
            .dispatch_once(&WorkerId::new("load-worker")?, &h.token())
            .await?;
        dispatch_times.push(start.elapsed().as_micros());
        match outcome {
            DispatchOutcome::Claimed(claim) => {
                let pool = pool.clone();
                let handler = handler.clone();
                let lane: usize = claim
                    .job
                    .effective_user
                    .as_str()
                    .strip_prefix("user-")
                    .expect("synthetic user")
                    .parse()?;
                let window = windows[lane % p.producers].clone();
                workers.spawn(async move {
                    let start = PostgresAttemptStartRepository::new(pool.clone());
                    let decline = PostgresDeclineRepository::new(pool.clone());
                    let terminal = PostgresTerminalCompletionRepository::new(pool.clone());
                    let retry = PostgresRetryRepository::new(pool);
                    let worker = ClaimWorker {
                        start: &start,
                        decline: &decline,
                        success: &terminal,
                        failure: &terminal,
                        retry: &retry,
                        cancellation: &terminal,
                        handler: handler.as_ref(),
                        decisions: &Decisions,
                        timing,
                        retry_policy: RetryPolicy::new(2).unwrap(),
                        outbox_limits: OutboxLimits::new(16).unwrap(),
                    };
                    let began = Instant::now();
                    assert!(matches!(
                        worker.execute(&claim).await?,
                        ClaimExecutionOutcome::Succeeded(
                            SuccessCompletionOutcome::Completed { .. }
                        )
                    ));
                    window.add_permits(1);
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(began.elapsed().as_micros())
                });
            }
            DispatchOutcome::Continue => {
                continuations += 1;
                tokio::task::yield_now().await;
            }
            DispatchOutcome::NoActiveQueue
            | DispatchOutcome::CapacityUnavailable
            | DispatchOutcome::RateUnavailable
            | DispatchOutcome::PartitionUnavailable => {
                unavailable += 1;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => panic!("unexpected load dispatch: {other:?}"),
        }
    }
    while let Some(result) = producers.join_next().await {
        admissions.extend(result?.map_err(erase_error)?);
    }
    let elapsed = started.elapsed();
    stop.send_replace(true);
    let mut observations = monitors
        .join_next()
        .await
        .expect("observer exists")?
        .map_err(erase_error)?;
    assert_eq!(admissions.len(), p.jobs());
    assert!(workers.is_empty());
    assert!(observations.samples > 0);
    h.counters(&partition).await?;
    let totals: (i64, i64, i64) = sqlx::query_as("SELECT count(*) FILTER (WHERE j.state='succeeded' AND j.previous_attempts=1),count(o.delivery_id),count(DISTINCT o.job_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id)").fetch_one(&h.pool).await?;
    let stored: Vec<(String, String, i64, Vec<u8>)> = sqlx::query_as(
        "SELECT job_id,effective_user,user_sequence,payload_bytes FROM scheduler_jobs WHERE application_reference='synthetic-load'",
    ).fetch_all(&h.pool).await?;
    let mut expected_jobs = HashMap::new();
    for producer in 0..p.producers {
        for step in 0..p.jobs_per_producer {
            let job = input(&partition, producer, step, p.producers, queues, expires);
            let JobPayload::Inline { bytes, .. } = job.payload else {
                unreachable!()
            };
            expected_jobs.insert(
                job.id.to_string(),
                (
                    job.effective_user.to_string(),
                    (step / queues) as i64 + 2,
                    bytes,
                ),
            );
        }
    }
    assert_eq!(stored.len(), p.jobs());
    for (id, effective_user, sequence, bytes) in stored {
        assert_eq!(
            expected_jobs.remove(&id),
            Some((effective_user, sequence, bytes))
        );
    }
    assert!(expected_jobs.is_empty());
    assert_eq!(
        inactive_snapshot(&h.pool, queues * p.producers).await?,
        inactive_before,
        "inactive queue metadata must remain unchanged during workload"
    );
    let expected = (p.registered + p.jobs()) as i64;
    assert_eq!(totals, (expected, expected, expected));
    for (_, deficit, funded, pending, head) in h.credits(&partition).await? {
        assert_eq!((deficit, funded, pending, head), (0, false, 0, None));
    }
    {
        let state = activity.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.next.values().sum::<u64>(), p.jobs() as u64);
        assert!(
            state.during_production > 0,
            "producer/handler overlap required"
        );
        println!(
            "dispatch_load {context} active_users={} jobs={} producers={} workers={} pool_max={} handler_ms={} pace_ms={} setup_us={} inactive_queues_checked={} workload_us={} peak_handlers={} handler_entries_during_production={} continuations={continuations} unavailable={unavailable}",
            queues * p.producers,
            p.jobs(),
            p.producers,
            p.workers,
            p.pool,
            p.handler_ms,
            p.pace_ms,
            setup_elapsed.as_micros(),
            inactive_before.len(),
            elapsed.as_micros(),
            state.maximum,
            state.during_production
        );
    }
    println!(
        "dispatch_load {context} observation=sampled_state samples={} interval_ms=5 pool_max_busy={} pool_zero_idle_samples={} lock_wait_rows={} max_lock_waiters={} max_observed_lock_age_us={} invariant_failures=0 truncated=false",
        observations.samples,
        observations.max_busy,
        observations.zero_idle,
        observations.lock_rows,
        observations.max_waiters,
        observations.max_wait_age_us
    );
    distribution(&context, "admission", &mut admissions);
    distribution(&context, "dispatch_opportunity", &mut dispatch_times);
    distribution(&context, "worker_execution", &mut executions);
    distribution(&context, "observer_query", &mut observations.query_us);
    pool.close().await;
    observer.close().await;
    Ok(())
}

pub async fn calibrate() -> Result<()> {
    let h = Harness::new().await?;
    let writer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("dispatch_load_writer"),
        )
        .await?;
    let mut blocker = h.pool.begin().await?;
    sqlx::query("SELECT FROM scheduler_capacity FOR UPDATE")
        .execute(&mut *blocker)
        .await?;
    let mut tasks = JoinSet::new();
    let pool = writer.clone();
    tasks.spawn(async move {
        sqlx::query("SELECT FROM scheduler_capacity FOR UPDATE")
            .execute(&pool)
            .await
    });
    loop {
        let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE NOT l.granted AND l.waitstart IS NOT NULL AND a.application_name='dispatch_load_writer' AND a.datid=(SELECT oid FROM pg_database WHERE datname=current_database()))").fetch_one(&h.pool).await?;
        if waiting {
            break;
        }
        assert!(!tasks.is_empty());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (_stop, rx) = watch::channel(true);
    let observations = observe(writer.clone(), h.pool.clone(), 3, rx)
        .await
        .map_err(erase_error)?;
    assert_eq!(observations.samples, 1);
    assert_eq!(observations.max_busy, 1);
    assert_eq!(observations.zero_idle, 1);
    assert!(observations.lock_rows > 0);
    assert!(observations.max_wait_age_us > 0);
    blocker.rollback().await?;
    tasks.join_next().await.expect("blocked query")??;
    println!(
        "dispatch_load observation=calibration pool_busy=1 pool_idle=0 lock_wait_detected=true invariant_failures=0"
    );
    writer.close().await;
    Ok(())
}
