use super::postgres::PostgresFixture;
use sqlx::PgPool;
use std::{
    num::NonZeroU16,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::PartitionDispatch;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub fn key(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}
pub fn user(index: usize) -> EffectiveUserId {
    EffectiveUserId::new(format!("user-{index}")).unwrap()
}
pub fn job_id(key: &PartitionKey, index: usize, sequence: usize) -> String {
    format!("{}-u{index}-j{sequence}", key.provider)
}

pub struct Harness {
    pub pool: PgPool,
    _fixture: PostgresFixture,
    pub coordinator: PostgresCoordinatorRepository,
    pub ring: PostgresRingPreparationRepository,
    pub claim: PostgresClaimRepository,
    pub start: PostgresAttemptStartRepository,
    pub completion: PostgresSuccessCompletionRepository,
    pub decline: PostgresDeclineRepository,
    pub retry: PostgresRetryRepository,
    pub worker: WorkerId,
    tokens: AtomicUsize,
}
impl Harness {
    pub async fn new() -> Result<Self> {
        let fixture = PostgresFixture::start().await?;
        let pool = fixture.pool.clone();
        migrate_postgres(&pool).await?;
        let version: String = sqlx::query_scalar("SHOW server_version")
            .fetch_one(&pool)
            .await?;
        println!("durable_dispatch postgres={version:?}");
        sqlx::query("INSERT INTO scheduler_capacity(max_pending) VALUES (100000)")
            .execute(&pool)
            .await?;
        Ok(Self {
            coordinator: PostgresCoordinatorRepository::new(pool.clone()),
            ring: PostgresRingPreparationRepository::new(pool.clone()),
            claim: PostgresClaimRepository::new(pool.clone()),
            start: PostgresAttemptStartRepository::new(pool.clone()),
            completion: PostgresSuccessCompletionRepository::new(pool.clone()),
            decline: PostgresDeclineRepository::new(pool.clone()),
            retry: PostgresRetryRepository::new(pool.clone()),
            worker: WorkerId::new("validation-worker")?,
            tokens: AtomicUsize::new(0),
            pool,
            _fixture: fixture,
        })
    }
    pub fn token(&self) -> LeaseToken {
        LeaseToken::new(format!(
            "validation-{}",
            self.tokens.fetch_add(1, Ordering::Relaxed)
        ))
        .unwrap()
    }
    pub async fn provision(
        &self,
        key: &PartitionKey,
        capacity: u32,
        scope: &str,
        provider_us: i64,
        user_us: i64,
    ) -> Result<()> {
        sqlx::query("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES ($1,$2,$3,1,$4,$5,1,3,4,12,16,10000,10000,$6,$7,$7)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(scope).bind(user_us).bind(provider_us).bind(capacity as i32).execute(&self.pool).await?;
        Ok(())
    }
    pub async fn admit_queue(
        &self,
        key: &PartitionKey,
        index: usize,
        weight: u32,
        costs: &[u32],
    ) -> Result<()> {
        self.admit_queue_from(key, index, costs, 0).await?;
        let outcome = PostgresQueueWeightRepository::new(self.pool.clone())
            .set_weight(&QueueWeightCommand {
                partition: key.clone(),
                effective_user: user(index),
                actor: ActorId::new("validation")?,
                reason: ErrorCode::new("test-weight")?,
                weight: Weight::new(weight)?,
            })
            .await?;
        assert!(matches!(
            outcome,
            QueueWeightOutcome::Changed { .. } | QueueWeightOutcome::AlreadyInRequestedState
        ));
        Ok(())
    }
    pub async fn admit_queue_from(
        &self,
        key: &PartitionKey,
        index: usize,
        costs: &[u32],
        offset: usize,
    ) -> Result<()> {
        let admission = PostgresAdmissionRepository::new(self.pool.clone());
        for (sequence, cost) in costs.iter().enumerate() {
            let sequence = sequence + offset;
            let input = NewJob {
                id: JobId::new(job_id(key, index, sequence))?,
                partition: key.clone(),
                effective_user: user(index),
                original_user: None,
                application_reference: ApplicationReferenceId::new("validation-request")?,
                cost: JobCost::new(*cost)?,
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![1],
                },
                expires_at: SystemTime::now() + Duration::from_secs(7200),
            };
            assert_eq!(admission.admit(&input).await?, AdmissionOutcome::Accepted);
        }
        Ok(())
    }
    pub fn dispatch<'a>(
        &'a self,
        key: &'a PartitionKey,
        owner: &'a CoordinatorId,
        budget: u16,
        capacity: u32,
    ) -> PartitionDispatch<'a> {
        let timing = ExecutionTiming::new(
            Duration::from_millis(20),
            Duration::from_secs(30),
            Duration::from_secs(60),
        )
        .unwrap();
        let handoff = HandoffLimits::new(
            capacity,
            Duration::from_secs(2),
            Duration::from_millis(1),
            ProviderLimits::new(Duration::from_micros(1), capacity).unwrap(),
            timing,
        )
        .unwrap();
        PartitionDispatch {
            coordinator: &self.coordinator,
            ring: &self.ring,
            claim: &self.claim,
            partition: key,
            owner,
            coordinator_lease: Duration::from_secs(30),
            visit_budget: NonZeroU16::new(budget).unwrap(),
            timing,
            handoff,
        }
    }
    pub async fn started(&self, claim: &ClaimedJob) -> Result<Box<StartedAttempt>> {
        let AttemptStartOutcome::Started(attempt) = self.start.start(claim).await? else {
            panic!("fixture claim must start");
        };
        Ok(attempt)
    }
    pub async fn complete(&self, attempt: &StartedAttempt) -> Result<()> {
        let event = SuccessEvent {
            event_type: EventType::new("job.succeeded")?,
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![1],
        };
        assert!(matches!(
            self.completion
                .complete_success(attempt, &event, OutboxLimits::new(16)?)
                .await?,
            SuccessCompletionOutcome::Completed { .. }
        ));
        Ok(())
    }
    pub async fn hold(&self, key: &PartitionKey, index: usize, held: bool) -> Result<()> {
        assert!(matches!(
            PostgresQueueHoldRepository::new(self.pool.clone())
                .set_held(
                    &QueueHoldCommand {
                        partition: key.clone(),
                        effective_user: user(index),
                        actor: ActorId::new("validation")?,
                        reason: ErrorCode::new("test-hold")?
                    },
                    held
                )
                .await?,
            QueueHoldOutcome::Changed | QueueHoldOutcome::AlreadyInRequestedState
        ));
        Ok(())
    }
    pub async fn next(&self, dispatch: &PartitionDispatch<'_>) -> Result<Box<ClaimedJob>> {
        self.next_for(dispatch, &self.worker).await
    }
    pub async fn next_for(
        &self,
        dispatch: &PartitionDispatch<'_>,
        worker: &WorkerId,
    ) -> Result<Box<ClaimedJob>> {
        for _ in 0..32 {
            match dispatch.dispatch_once(worker, &self.token()).await? {
                wdrr_scheduler_runtime::DispatchOutcome::Claimed(claim) => {
                    assert_eq!(&claim.worker, worker);
                    return Ok(claim);
                }
                wdrr_scheduler_runtime::DispatchOutcome::Continue => {}
                other => panic!("eligible fixture failed to progress: {other:?}"),
            }
        }
        panic!("bounded fixture failed to claim within 32 opportunities")
    }
    pub async fn counters(&self, key: &PartitionKey) -> Result<()> {
        let row:(i64,i64,i32,i64,i32,i64)=sqlx::query_as("SELECT p.pending_count,count(*) FILTER (WHERE j.state IN ('pending','leased','retry_wait')),p.in_flight,count(*) FILTER (WHERE j.state='leased'),p.unstarted,count(*) FILTER (WHERE j.state='leased' AND j.attempt_started_at IS NULL) FROM scheduler_partitions p LEFT JOIN scheduler_jobs j USING (namespace,tenant,provider) WHERE p.namespace=$1 AND p.tenant=$2 AND p.provider=$3 GROUP BY p.pending_count,p.in_flight,p.unstarted")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).fetch_one(&self.pool).await?;
        assert_eq!(row.0, row.1);
        assert_eq!(i64::from(row.2), row.3);
        assert_eq!(i64::from(row.4), row.5);
        let global:(i64,i64)=sqlx::query_as("SELECT pending_count,(SELECT count(*) FROM scheduler_jobs WHERE state IN ('pending','leased','retry_wait')) FROM scheduler_capacity").fetch_one(&self.pool).await?;
        assert_eq!(global.0, global.1);
        Ok(())
    }
    pub async fn credits(
        &self,
        key: &PartitionKey,
    ) -> Result<Vec<(String, i64, bool, i64, Option<i64>)>> {
        Ok(sqlx::query_as("SELECT effective_user,deficit,visit_funded,pending_count,head_sequence FROM scheduler_user_queues WHERE namespace=$1 AND tenant=$2 AND provider=$3 ORDER BY ring_position")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).fetch_all(&self.pool).await?)
    }
}
