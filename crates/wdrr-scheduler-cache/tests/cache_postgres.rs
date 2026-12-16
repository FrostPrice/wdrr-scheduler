#![cfg(feature = "redis")]
mod support {
    pub mod postgres;
}
use std::{
    num::NonZeroU16,
    sync::Arc,
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use testcontainers_modules::{
    redis::Redis,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
async fn seed(f: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity(max_pending) VALUES(10)")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES('sample','tenant','provider',1,'provider',1,1,2,2,2,16,10,10,1,2,2)").execute(&f.pool).await?;
    let admission = PostgresAdmissionRepository::new(f.pool.clone());
    for id in ["first", "second"] {
        admission
            .admit(&NewJob {
                id: JobId::new(id)?,
                partition: key(),
                effective_user: EffectiveUserId::new("user")?,
                original_user: None,
                application_reference: ApplicationReferenceId::new("request")?,
                cost: JobCost::new(1)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![],
                },
                expires_at: SystemTime::now() + Duration::from_secs(3600),
            })
            .await?;
    }
    sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES('provider','sample','tenant','provider','user',1,clock_timestamp()-interval '1 second') ON CONFLICT DO NOTHING").execute(&f.pool).await?;
    Ok(())
}
fn repositories(f: &PostgresFixture) -> ProjectionRepositories {
    let repo = Arc::new(PostgresInspectionRepository::new(f.pool.clone()));
    ProjectionRepositories {
        provider_rate: Arc::new(PostgresProviderRateRepository::new(f.pool.clone())),
        user_rate: Arc::new(PostgresUserRateRepository::new(f.pool.clone())),
        provider_concurrency: Arc::new(PostgresProviderConcurrencyRepository::new(f.pool.clone())),
        unstarted_capacity: Arc::new(PostgresUnstartedCapacityRepository::new(f.pool.clone())),
        health: repo.clone(),
        queues: repo.clone(),
        wake: repo,
    }
}
fn codec() -> ProjectionCodec {
    ProjectionCodec::new("deployment", CacheEntryLimit::new(16_384).unwrap()).unwrap()
}
async fn redis() -> (ContainerAsync<Redis>, Arc<RedisProjectionStore>) {
    let container = Redis::default()
        .with_tag("7.4-alpine")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let store = Arc::new(RedisProjectionStore::new(
        redis::Client::open(format!("redis://{host}:{port}/")).unwrap(),
        RedisCacheSettings::new(
            Duration::from_secs(30),
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .unwrap(),
    ));
    (container, store)
}
fn cache(f: &PostgresFixture, store: Arc<RedisProjectionStore>) -> Arc<MemoryProjectionCache> {
    Arc::new(
        MemoryProjectionCache::new(
            Arc::new(repositories(f)),
            Arc::new(SystemMonotonicClock::new()),
            codec(),
            MemoryCacheSettings::new(20, Duration::from_secs(30), Duration::from_secs(2)).unwrap(),
        )
        .unwrap()
        .with_redis_store(store),
    )
}
fn requests() -> Vec<ProjectionRequest> {
    vec![
        ProjectionKey::ProviderRate(key()),
        ProjectionKey::UserRate(
            UserRateScope::ProviderOnly.key(&key(), &EffectiveUserId::new("user").unwrap()),
        ),
        ProjectionKey::ProviderConcurrency(key()),
        ProjectionKey::UnstartedCapacity(key()),
        ProjectionKey::PartitionHealth(key()),
        ProjectionKey::ActiveQueues {
            partition: key(),
            page: ActiveQueuePage::new(None, 1).unwrap(),
        },
        ProjectionKey::Wake {
            partition: key(),
            limit: EligibilityLimit::new(1).unwrap(),
        },
    ]
    .into_iter()
    .map(ProjectionRequest::new)
    .collect()
}
async fn stored(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('partitions',(SELECT jsonb_agg(p) FROM scheduler_partitions p),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY scope,effective_user) FROM scheduler_user_rates r),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await
}
#[tokio::test]
#[ignore = "requires Docker for isolated PostgreSQL and Redis fixtures"]
async fn postgres_projections_rebuild_after_exact_loss_and_cache_outage_without_durable_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let (redis, store) = redis().await;
    let cache = cache(&f, store.clone());
    let requests = requests();
    let before = stored(&f).await?;
    for request in &requests {
        let source = cache.read(request).await?;
        assert_eq!(source.origin, ProjectionOrigin::Source);
        assert!(source.value.is_some());
        assert_eq!(cache.read(request).await?.origin, ProjectionOrigin::Memory);
        cache.clear();
        let l2 = cache.read(request).await?;
        assert_eq!(l2.origin, ProjectionOrigin::Redis);
        assert_eq!(l2.value, source.value);
        store.remove(&codec().identity(request.key())?).await?;
        cache.clear();
        assert_eq!(cache.read(request).await?.origin, ProjectionOrigin::Source);
    }
    assert_eq!(stored(&f).await?, before);
    let policy = &requests[0];
    let changed = PostgresProviderRateRepository::new(f.pool.clone())
        .set_provider_rate(&ProviderRateCommand {
            partition: key(),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("policy-update")?,
            rate: ProviderRateLimit::new(Duration::from_micros(2))?,
        })
        .await?;
    assert!(matches!(changed, ProviderRateOutcome::Changed(_)));
    cache.clear();
    // The old Redis observation remains visible unless a caller supplies its known floor.
    let old = cache.read(policy).await?;
    assert_eq!(old.origin, ProjectionOrigin::Redis);
    assert_eq!(
        old.value.as_ref().and_then(ProjectionValue::policy_version),
        Some(1)
    );
    let floor = ProjectionRequest::with_minimum_version(policy.key().clone(), 2)?;
    let current = cache.read(&floor).await?;
    assert_eq!(current.origin, ProjectionOrigin::Source);
    assert_eq!(
        current
            .value
            .as_ref()
            .and_then(ProjectionValue::policy_version),
        Some(2)
    );
    let before = stored(&f).await?;
    for request in &requests {
        store.remove(&codec().identity(request.key())?).await?;
    }
    cache.clear();
    let report = cache
        .refresh(&requests, ProjectionBatchLimit::new(7)?)
        .await?;
    assert_eq!(
        report,
        RefreshReport {
            attempted: 7,
            stored: 7,
            uncached: 0,
            missing: 0
        }
    );
    assert_eq!(stored(&f).await?, before);
    redis.stop().await?;
    cache.clear();
    for request in &requests {
        assert_eq!(cache.read(request).await?.origin, ProjectionOrigin::Source);
    }
    assert_eq!(stored(&f).await?, before);
    f.pool.close().await;
    assert_eq!(cache.read(policy).await?.origin, ProjectionOrigin::Memory);
    cache.clear();
    assert_eq!(
        cache.read(policy).await,
        Err(CacheReadError::Source(InspectionError::Unavailable))
    );
    Ok(())
}
fn timing() -> (ExecutionTiming, HandoffLimits) {
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap();
    let handoff = HandoffLimits::new(
        2,
        Duration::from_secs(10),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2).unwrap(),
        timing,
    )
    .unwrap();
    (timing, handoff)
}
#[tokio::test]
#[ignore = "requires Docker for isolated PostgreSQL and Redis fixtures"]
async fn stale_cached_ready_advice_cannot_bypass_holds_fifo_fences_or_attempt_start()
-> Result<(), Box<dyn std::error::Error>> {
    let (timing, handoff) = timing();
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let (_redis, store) = redis().await;
    let cache = cache(&f, store);
    let advice = CachedPartitionWakeRepository::new(cache.clone());
    let limit = EligibilityLimit::new(1)?;
    let ready = advice.partition_wake_hint(&key(), limit).await?.unwrap();
    assert!(ready.complete && ready.next_timed_opportunity_at.is_some());
    let command = QueueHoldCommand {
        partition: key(),
        effective_user: EffectiveUserId::new("user")?,
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("pause-queue")?,
    };
    let hold = PostgresQueueHoldRepository::new(f.pool.clone());
    hold.set_held(&command, true).await?;
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await?,
        Some(ready.clone())
    );
    let p = key();
    let owner = CoordinatorId::new("owner")?;
    let coordinator = PostgresCoordinatorRepository::new(f.pool.clone());
    let fence = coordinator
        .acquire(&p, &owner, Duration::from_secs(60))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(f.pool.clone());
    assert!(!matches!(
        ring.prepare(
            &p,
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap()
        )
        .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    let first = PreparedHead {
        effective_user: EffectiveUserId::new("user")?,
        job_id: JobId::new("first")?,
    };
    let second = PreparedHead {
        effective_user: first.effective_user.clone(),
        job_id: JobId::new("second")?,
    };
    let claims = PostgresClaimRepository::new(f.pool.clone());
    let worker = WorkerId::new("worker")?;
    assert_eq!(
        claims
            .claim(
                &p,
                &owner,
                fence,
                &first,
                &worker,
                &LeaseToken::new("held")?,
                ClaimTiming::new(timing, handoff).unwrap()
            )
            .await?,
        ClaimOutcome::StaleCandidate
    );
    hold.set_held(&command, false).await?;
    assert!(matches!(
        ring.prepare(
            &p,
            &owner,
            fence,
            NonZeroU16::new(10).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap()
        )
        .await?,
        RingPreparationOutcome::Candidate(_)
    ));
    assert_eq!(
        claims
            .claim(
                &p,
                &owner,
                SchedulerFence::new(fence.get() + 1)?,
                &first,
                &worker,
                &LeaseToken::new("wrong-fence")?,
                ClaimTiming::new(timing, handoff).unwrap()
            )
            .await?,
        ClaimOutcome::StaleCoordinator
    );
    assert_eq!(
        claims
            .claim(
                &p,
                &owner,
                fence,
                &second,
                &worker,
                &LeaseToken::new("wrong-head")?,
                ClaimTiming::new(timing, handoff).unwrap()
            )
            .await?,
        ClaimOutcome::StaleCandidate
    );
    let claim = match claims
        .claim(
            &p,
            &owner,
            fence,
            &first,
            &worker,
            &LeaseToken::new("current")?,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    {
        ClaimOutcome::Claimed(c) => c,
        other => panic!("unexpected claim: {other:?}"),
    };
    hold.set_held(&command, true).await?;
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await?,
        Some(ready)
    );
    let starts = PostgresAttemptStartRepository::new(f.pool.clone());
    assert_eq!(
        starts.start(&claim).await?,
        AttemptStartOutcome::Blocked(AttemptStartBlock::QueueHeld)
    );
    hold.set_held(&command, false).await?;
    let started = match starts.start(&claim).await? {
        AttemptStartOutcome::Started(a) => a,
        other => panic!("unexpected start: {other:?}"),
    };
    assert_eq!(started.claim().job.id, JobId::new("first")?);
    assert_eq!(
        starts.start(&claim).await?,
        AttemptStartOutcome::AlreadyStarted
    );
    let observed = PostgresInspectionRepository::new(f.pool.clone())
        .job(&JobId::new("second")?)
        .await?
        .unwrap();
    assert_eq!(
        (observed.state, observed.attempt_count),
        (StoredJobState::Pending, 0)
    );
    Ok(())
}

struct StopCoordinator {
    inner: PostgresCoordinatorRepository,
    stop: tokio::sync::watch::Sender<bool>,
    calls: std::sync::atomic::AtomicUsize,
    stop_after: usize,
}
impl CoordinatorRepository for StopCoordinator {
    fn acquire<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        lease: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async move {
            if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == self.stop_after {
                self.stop.send_replace(true);
                return Ok(None);
            }
            self.inner.acquire(partition, owner, lease).await
        })
    }
    fn renew<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        lease: Duration,
    ) -> CoordinatorFuture<'a> {
        self.inner.renew(partition, owner, fence, lease)
    }
}
struct CountAdvice {
    inner: CachedPartitionWakeRepository,
    reads: std::sync::atomic::AtomicUsize,
}
impl PartitionWakeInspectionRepository for CountAdvice {
    fn partition_wake_hint<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
        Box::pin(async move {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.partition_wake_hint(partition, limit).await
        })
    }
}
struct NeverHandler;
impl JobHandler for NeverHandler {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        unreachable!("future FIFO head cannot execute from cached advice")
    }
}
impl wdrr_scheduler_runtime::WorkerDecisions for NeverHandler {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        unreachable!()
    }
}
struct Tokens(std::sync::atomic::AtomicUsize);
impl wdrr_scheduler_runtime::LeaseTokenSource for Tokens {
    fn next_token(&self) -> LeaseToken {
        LeaseToken::new(format!(
            "token-{}",
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ))
        .unwrap()
    }
}
#[tokio::test]
#[ignore = "requires Docker for isolated PostgreSQL and Redis fixtures"]
async fn continuous_runner_and_pool_keep_polling_under_far_future_cached_advice_and_redis_loss()
-> Result<(), Box<dyn std::error::Error>> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wdrr_scheduler_runtime::*;
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()+interval '10 minutes'")
        .execute(&f.pool)
        .await?;
    let (redis, store) = redis().await;
    let cache = cache(&f, store);
    let cached = CachedPartitionWakeRepository::new(cache.clone());
    let limit = EligibilityLimit::new(1)?;
    let old = cached.observation(&key(), limit).await?;
    let Some(ProjectionValue::Wake(old)) = old.value else {
        panic!("missing wake observation")
    };
    assert!(
        old.next_timed_opportunity_at
            .unwrap()
            .duration_since(old.observed_at)?
            > Duration::from_secs(500)
    );
    // Both lanes must have a dispatch opportunity before the pool's stop marker.
    for (pool_mode, l2_mode, outage) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        if l2_mode || outage {
            cache.clear();
        }
        if outage {
            redis.stop().await?;
        }
        let (tx, mut rx) = tokio::sync::watch::channel(false);
        let coordinator = StopCoordinator {
            inner: PostgresCoordinatorRepository::new(f.pool.clone()),
            stop: tx,
            calls: AtomicUsize::new(0),
            stop_after: if pool_mode { 3 } else { 2 },
        };
        let advice = CountAdvice {
            inner: cached.clone(),
            reads: AtomicUsize::new(0),
        };
        let hints = PartitionWakeHints::new(
            &advice,
            limit,
            Duration::from_millis(100),
            Duration::from_millis(1),
        )?;
        let ring = PostgresRingPreparationRepository::new(f.pool.clone());
        let claims = PostgresClaimRepository::new(f.pool.clone());
        let starts = PostgresAttemptStartRepository::new(f.pool.clone());
        let declines = PostgresDeclineRepository::new(f.pool.clone());
        let terminal = PostgresTerminalCompletionRepository::new(f.pool.clone());
        let retry = PostgresRetryRepository::new(f.pool.clone());
        let partition = key();
        let owner = CoordinatorId::new("owner")?;
        let worker = WorkerId::new("worker")?;
        let other = WorkerId::new("other")?;
        let tokens = Tokens(AtomicUsize::new(0));
        let (timing, handoff) = timing();
        let lane = |worker_id| PartitionRunner {
            dispatch: PartitionDispatch {
                coordinator: &coordinator,
                ring: &ring,
                claim: &claims,
                partition: &partition,
                owner: &owner,
                coordinator_lease: Duration::from_secs(60),
                visit_budget: NonZeroU16::new(1).unwrap(),
                timing,
                handoff,
            },
            worker: ClaimWorker {
                start: &starts,
                decline: &declines,
                success: &terminal,
                failure: &terminal,
                retry: &retry,
                cancellation: &terminal,
                handler: &NeverHandler,
                decisions: &NeverHandler,
                timing,
                retry_policy: RetryPolicy::new(2).unwrap(),
                outbox_limits: OutboxLimits::new(16).unwrap(),
            },
            worker_id,
            tokens: &tokens,
            settings: PartitionRunSettings::new(
                Duration::from_secs(1),
                Duration::from_millis(50),
                Duration::from_millis(20),
                NonZeroU16::new(1).unwrap(),
            )
            .unwrap(),
        };
        // This is a broad functional deadlock/polling guard, not a latency SLO.
        tokio::time::timeout(Duration::from_secs(5), async {
            if pool_mode {
                PartitionPool::new(vec![lane(&worker), lane(&other)])
                    .unwrap()
                    .run_with_wake_hints(&mut rx, &hints)
                    .await
                    .unwrap();
            } else {
                lane(&worker)
                    .run_with_wake_hints(&mut rx, &hints)
                    .await
                    .unwrap();
            }
        })
        .await?;
        assert_eq!(
            coordinator.calls.load(Ordering::SeqCst),
            coordinator.stop_after
        );
        assert!(advice.reads.load(Ordering::SeqCst) > 0);
    }
    let unauthorized: i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE lease_token IS NOT NULL OR previous_attempts <> 0").fetch_one(&f.pool).await?;
    assert_eq!(unauthorized, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT pending_count FROM scheduler_capacity")
            .fetch_one(&f.pool)
            .await?,
        2
    );
    Ok(())
}
