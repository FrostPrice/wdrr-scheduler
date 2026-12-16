use super::validation::{Harness, Result, job_id, key, user};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{
    collections::HashSet,
    io,
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, oneshot, watch},
    task::JoinSet,
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::{
    ClaimExecutionError, ClaimExecutionOutcome, ClaimWorker, DispatchOutcome, WorkerDecisions,
};

#[derive(Default)]
struct Activity {
    active: HashSet<EffectiveUserId>,
    attempts: Vec<StartedAttempt>,
    peak: usize,
}
struct Guard(Arc<Mutex<Activity>>, EffectiveUserId);
impl Drop for Guard {
    fn drop(&mut self) {
        assert!(self.0.lock().unwrap().active.remove(&self.1));
    }
}
struct Handler {
    activity: Arc<Mutex<Activity>>,
    entered: Mutex<Option<oneshot::Sender<StartedAttempt>>>,
    gate: Option<Arc<Notify>>,
}
impl JobHandler for Handler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            let effective_user = attempt.claim().job.effective_user.clone();
            {
                let mut activity = self.activity.lock().unwrap();
                assert!(activity.active.insert(effective_user.clone()));
                assert!(activity.active.len() <= 3);
                activity.peak = activity.peak.max(activity.active.len());
                activity.attempts.push(attempt.clone());
            }
            let _guard = Guard(self.activity.clone(), effective_user);
            if let Some(sender) = self.entered.lock().unwrap().take() {
                sender.send(attempt.clone()).unwrap();
            }
            if let Some(gate) = &self.gate {
                gate.notified().await;
            } else {
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            HandlerOutcome::Succeeded
        })
    }
}
struct Decisions;
fn unexpected() -> ErrorCode {
    ErrorCode::new("unexpected-drill-outcome").unwrap()
}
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
        Err(unexpected())
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<CompletionEvent, ErrorCode> {
        Err(unexpected())
    }
    fn retry_delay(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<Duration, ErrorCode> {
        Err(unexpected())
    }
}
type CompletionReceipt = (DeliveryId, TransitionVersion);

/// Fault injection after the real transaction returns, before its caller sees success.
struct SuppressCommittedResponse {
    inner: PostgresSuccessCompletionRepository,
    receipt: Mutex<Option<oneshot::Sender<CompletionReceipt>>>,
}
impl SuccessCompletionRepository for SuppressCommittedResponse {
    fn complete_success<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a SuccessEvent,
        limits: OutboxLimits,
    ) -> SuccessCompletionFuture<'a> {
        Box::pin(async move {
            let outcome = self.inner.complete_success(attempt, event, limits).await?;
            let SuccessCompletionOutcome::Completed {
                delivery_id,
                transition_version,
            } = outcome
            else {
                panic!("fault must suppress the first committed completion");
            };
            self.receipt
                .lock()
                .unwrap()
                .take()
                .expect("one injected response loss")
                .send((delivery_id, transition_version))
                .expect("controller remains alive");
            Err(SuccessCompletionError::Unavailable)
        })
    }
}

type Workers = JoinSet<std::result::Result<ClaimExecutionOutcome, ClaimExecutionError>>;
fn spawn(
    workers: &mut Workers,
    pool: &PgPool,
    claim: Box<ClaimedJob>,
    handler: Arc<Handler>,
    timing: ExecutionTiming,
) -> tokio::task::AbortHandle {
    spawn_with_completion(workers, pool, pool, claim, handler, timing)
}
fn spawn_with_completion(
    workers: &mut Workers,
    pool: &PgPool,
    completion_pool: &PgPool,
    claim: Box<ClaimedJob>,
    handler: Arc<Handler>,
    timing: ExecutionTiming,
) -> tokio::task::AbortHandle {
    let success = Arc::new(PostgresSuccessCompletionRepository::new(
        completion_pool.clone(),
    ));
    spawn_with_success(workers, pool, success, claim, handler, timing)
}
fn spawn_with_success(
    workers: &mut Workers,
    pool: &PgPool,
    success: Arc<dyn SuccessCompletionRepository>,
    claim: Box<ClaimedJob>,
    handler: Arc<Handler>,
    timing: ExecutionTiming,
) -> tokio::task::AbortHandle {
    let pool = pool.clone();
    workers.spawn(async move {
        let start = PostgresAttemptStartRepository::new(pool.clone());
        let decline = PostgresDeclineRepository::new(pool.clone());
        let terminal = PostgresTerminalCompletionRepository::new(pool.clone());
        let retry = PostgresRetryRepository::new(pool);
        ClaimWorker {
            start: &start,
            decline: &decline,
            success: success.as_ref(),
            failure: &terminal,
            cancellation: &terminal,
            retry: &retry,
            handler: handler.as_ref(),
            decisions: &Decisions,
            timing,
            retry_policy: RetryPolicy::new(2).unwrap(),
            outbox_limits: OutboxLimits::new(16).unwrap(),
        }
        .execute(&claim)
        .await
    })
}
fn succeeded(outcome: ClaimExecutionOutcome) {
    assert!(matches!(
        outcome,
        ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
    ));
}
async fn progress(activity: &Mutex<Activity>) {
    while activity.lock().unwrap().attempts.len() < 2 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
async fn produce(h: &Harness, partition: &PartitionKey) -> Result<()> {
    for offset in 2..5 {
        let (a, b) = tokio::join!(
            h.admit_queue_from(partition, 2, &[1], offset),
            h.admit_queue_from(partition, 3, &[1], offset)
        );
        a?;
        b?;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    Ok(())
}
async fn drive(
    h: &Harness,
    partition: &PartitionKey,
    owner: watch::Receiver<CoordinatorId>,
    ack: watch::Sender<CoordinatorId>,
    handler: Arc<Handler>,
    count: usize,
    lane: Arc<tokio::sync::Mutex<()>>,
) -> Result<()> {
    let timing = ExecutionTiming::new(
        Duration::from_secs(5),
        Duration::from_secs(10),
        Duration::from_secs(20),
    )?;
    let mut workers = Workers::new();
    let mut complete = 0;
    while complete < count {
        while let Some(result) = workers.try_join_next() {
            succeeded(result??);
            complete += 1;
        }
        if complete == count {
            break;
        }
        if workers.len() >= 2 {
            succeeded(workers.join_next().await.unwrap()??);
            complete += 1;
            continue;
        }
        h.counters(partition).await?;
        let inconsistent: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM scheduler_user_queues q WHERE q.pending_count <> (SELECT count(*) FROM scheduler_jobs j WHERE j.effective_user=q.effective_user AND j.state IN ('pending','leased','retry_wait')) OR q.head_sequence IS DISTINCT FROM (SELECT min(j.user_sequence) FROM scheduler_jobs j WHERE j.effective_user=q.effective_user AND j.state IN ('pending','leased','retry_wait')) OR (SELECT count(*) FROM scheduler_jobs j WHERE j.effective_user=q.effective_user AND j.state='leased')>1",
        ).fetch_one(&h.pool).await?;
        assert_eq!(inconsistent, 0);
        let in_flight: i32 = sqlx::query_scalar("SELECT in_flight FROM scheduler_partitions")
            .fetch_one(&h.pool)
            .await?;
        assert!(in_flight <= 3);
        let _dispatch_guard = lane.lock().await;
        let current = owner.borrow().clone();
        ack.send_replace(current.clone());
        let mut dispatch = h.dispatch(partition, &current, 4, 3);
        dispatch.timing = timing;
        dispatch.handoff = HandoffLimits::new(
            3,
            Duration::from_secs(1),
            Duration::from_millis(1),
            ProviderLimits::new(Duration::from_micros(1), 3)?,
            timing,
        )?;
        match dispatch.dispatch_once(&h.worker, &h.token()).await? {
            DispatchOutcome::Claimed(claim) => {
                spawn(&mut workers, &h.pool, claim, handler.clone(), timing);
            }
            DispatchOutcome::Continue
            | DispatchOutcome::NoActiveQueue
            | DispatchOutcome::CapacityUnavailable
            | DispatchOutcome::RateUnavailable
            | DispatchOutcome::PartitionUnavailable
            | DispatchOutcome::CoordinatorUnavailable
            | DispatchOutcome::StaleCoordinator => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
    assert!(workers.is_empty());
    Ok(())
}

pub async fn run(scenario: &str) -> Result<()> {
    if std::env::var_os("WDRR_TEST_DATABASE_URL").is_some() {
        return Err(io::Error::other("resilience drills refuse existing databases").into());
    }
    let h = Harness::new().await?;
    let partition = key(scenario);
    h.provision(&partition, 3, "provider", 1, 1).await?;
    for lane in 0..4 {
        h.admit_queue(&partition, lane, 1, &[1, 1]).await?;
    }
    let old_owner = CoordinatorId::new("coordinator-a")?;
    let timing = ExecutionTiming::new(
        Duration::from_secs(5),
        Duration::from_secs(10),
        Duration::from_secs(20),
    )?;
    let mut dispatch = h.dispatch(&partition, &old_owner, 4, 3);
    dispatch.timing = timing;
    dispatch.handoff = HandoffLimits::new(
        3,
        Duration::from_secs(1),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 3)?,
        timing,
    )?;
    let victim = h.next(&dispatch).await?;
    assert_eq!(victim.job.id, JobId::new(job_id(&partition, 0, 0))?);
    let activity = Arc::new(Mutex::new(Activity::default()));
    let gate = Arc::new(Notify::new());
    let (entered, received) = oneshot::channel();
    let victim_handler = Arc::new(Handler {
        activity: activity.clone(),
        entered: Mutex::new(Some(entered)),
        gate: Some(gate.clone()),
    });
    let mut victim_workers = Workers::new();
    let completion_pool = if matches!(scenario, "completion-loss" | "completion-ack-loss") {
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(
                (*h.pool.connect_options())
                    .clone()
                    .application_name("resilience_interrupted_completion"),
            )
            .await?
    } else {
        h.pool.clone()
    };
    let (receipt_tx, receipt_rx) = oneshot::channel();
    let abort = if scenario == "completion-ack-loss" {
        let success = Arc::new(SuppressCommittedResponse {
            inner: PostgresSuccessCompletionRepository::new(completion_pool.clone()),
            receipt: Mutex::new(Some(receipt_tx)),
        });
        spawn_with_success(
            &mut victim_workers,
            &h.pool,
            success,
            victim,
            victim_handler,
            timing,
        )
    } else {
        spawn_with_completion(
            &mut victim_workers,
            &h.pool,
            &completion_pool,
            victim,
            victim_handler,
            timing,
        )
    };
    let original = received.await?;
    let old_lease = h
        .coordinator
        .acquire(&partition, &old_owner, Duration::from_secs(30))
        .await?
        .unwrap();
    let candidate = loop {
        match h
            .ring
            .prepare(
                &partition,
                &old_owner,
                old_lease.fence,
                NonZeroU16::new(4).unwrap(),
                ClaimTiming::new(dispatch.timing, dispatch.handoff).unwrap(),
            )
            .await?
        {
            RingPreparationOutcome::Candidate(candidate) => break candidate,
            RingPreparationOutcome::Continue => tokio::task::yield_now().await,
            other => panic!("expected a cached candidate: {other:?}"),
        }
    };
    let handler = Arc::new(Handler {
        activity: activity.clone(),
        entered: Mutex::new(None),
        gate: None,
    });
    let (owner_tx, owner_rx) = watch::channel(old_owner.clone());
    let (ack_tx, mut ack_rx) = watch::channel(old_owner.clone());
    let total = if scenario == "connection-loss" {
        15
    } else {
        14
    };
    let foreground = if scenario == "worker-loss" {
        total
    } else {
        total - 1
    };
    let lane = Arc::new(tokio::sync::Mutex::new(()));
    let fault_lane = lane.clone();
    let fault = async {
        progress(&activity).await;
        match scenario {
            "worker-loss" => {
                abort.abort();
                assert!(
                    victim_workers
                        .join_next()
                        .await
                        .unwrap()
                        .unwrap_err()
                        .is_cancelled()
                );
                let recovery = PostgresStartedLeaseRecoveryRepository::new(h.pool.clone());
                assert!(
                    recovery
                        .recover_expired(
                            NonZeroU16::new(4).unwrap(),
                            RetryPolicy::new(2)?,
                            Duration::from_millis(1)
                        )
                        .await?
                        .retried
                        .is_empty()
                );
                loop {
                    let expired: bool = sqlx::query_scalar("SELECT clock_timestamp() >= lease_expires_at FROM scheduler_jobs WHERE job_id=$1").bind(original.claim().job.id.as_str()).fetch_one(&h.pool).await?;
                    if expired {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let _dispatch_guard = fault_lane.lock().await;
                let (a, b) = tokio::join!(
                    recovery.recover_expired(
                        NonZeroU16::new(4).unwrap(),
                        RetryPolicy::new(2)?,
                        Duration::from_millis(1)
                    ),
                    recovery.recover_expired(
                        NonZeroU16::new(4).unwrap(),
                        RetryPolicy::new(2)?,
                        Duration::from_millis(1)
                    )
                );
                let retried: Vec<_> = a?.retried.into_iter().chain(b?.retried).collect();
                assert_eq!(retried, vec![original.claim().job.id.clone()]);
                assert!(
                    recovery
                        .recover_expired(
                            NonZeroU16::new(4).unwrap(),
                            RetryPolicy::new(2)?,
                            Duration::from_millis(1)
                        )
                        .await?
                        .retried
                        .is_empty()
                );
                let event = SuccessEvent {
                    event_type: EventType::new("job.succeeded")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![1],
                };
                assert_eq!(
                    h.completion
                        .complete_success(&original, &event, OutboxLimits::new(16)?)
                        .await?,
                    SuccessCompletionOutcome::StaleLease
                );
            }
            "takeover" => {
                let lease = old_lease;
                let next_owner = CoordinatorId::new("coordinator-b")?;
                owner_tx.send_replace(next_owner.clone());
                ack_rx.wait_for(|owner| owner == &next_owner).await?;
                sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=statement_timestamp()-interval '1 second' WHERE provider=$1 AND coordinator_owner=$2").bind(partition.provider.as_str()).bind(old_owner.as_str()).execute(&h.pool).await?;
                let next = loop {
                    if let Some(lease) = h
                        .coordinator
                        .acquire(&partition, &next_owner, Duration::from_secs(30))
                        .await?
                    {
                        break lease;
                    }
                    tokio::task::yield_now().await;
                };
                assert!(next.fence > lease.fence);
                loop {
                    match h
                        .ring
                        .prepare(
                            &partition,
                            &old_owner,
                            lease.fence,
                            NonZeroU16::new(4).unwrap(),
                            ClaimTiming::new(dispatch.timing, dispatch.handoff).unwrap(),
                        )
                        .await?
                    {
                        RingPreparationOutcome::StaleCoordinator => break,
                        RingPreparationOutcome::PartitionUnavailable => {
                            tokio::task::yield_now().await
                        }
                        other => panic!("old preparation authority survived: {other:?}"),
                    }
                }
                loop {
                    match h
                        .claim
                        .claim(
                            &partition,
                            &old_owner,
                            lease.fence,
                            &candidate,
                            &h.worker,
                            &h.token(),
                            ClaimTiming::new(timing, dispatch.handoff).unwrap(),
                        )
                        .await?
                    {
                        ClaimOutcome::StaleCoordinator => break,
                        ClaimOutcome::PartitionUnavailable => tokio::task::yield_now().await,
                        other => panic!("old claim authority survived: {other:?}"),
                    }
                }
                gate.notify_one();
                succeeded(victim_workers.join_next().await.unwrap()??);
            }
            "completion-ack-loss" => {
                gate.notify_one();
                let receipt = receipt_rx.await?;
                let result = victim_workers.join_next().await.expect("victim worker")?;
                assert!(matches!(
                    result,
                    Err(ClaimExecutionError::Success(
                        SuccessCompletionError::Unavailable
                    ))
                ));
                let stored: (String,Option<String>,i32,i64) = sqlx::query_as(
                    "SELECT j.state,j.lease_token,j.previous_attempts,count(o.delivery_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.job_id=$1 GROUP BY j.state,j.lease_token,j.previous_attempts",
                ).bind(original.claim().job.id.as_str()).fetch_one(&h.pool).await?;
                assert_eq!(stored, ("succeeded".into(), None, 1, 1));
                h.counters(&partition).await?;
                completion_pool.close().await;
                let event = SuccessEvent {
                    event_type: EventType::new("job.succeeded")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![1],
                };
                replay_completion(&h, &original, &event, receipt).await?;
                let recovery = PostgresStartedLeaseRecoveryRepository::new(h.pool.clone());
                assert!(
                    recovery
                        .recover_expired(
                            NonZeroU16::new(4).unwrap(),
                            RetryPolicy::new(2)?,
                            Duration::from_millis(1)
                        )
                        .await?
                        .retried
                        .is_empty()
                );
                println!(
                    "concurrent_resilience observation=committed_response_loss worker_unavailable=true durable_success=true cleared_lease=true handler_replays=0 terminal_replays=2 stable_delivery_version=true outbox=1"
                );
            }
            "completion-loss" => {
                completion_fault(&h, &original, &completion_pool, &gate, &mut victim_workers)
                    .await?;
            }
            "connection-loss" => {
                connection_fault(&h, &partition).await?;
                gate.notify_one();
                succeeded(victim_workers.join_next().await.unwrap()??);
            }
            _ => unreachable!(),
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    tokio::try_join!(
        drive(&h, &partition, owner_rx, ack_tx, handler, foreground, lane),
        produce(&h, &partition),
        fault,
    )?;
    h.counters(&partition).await?;
    {
        let state = activity.lock().unwrap();
        assert!(state.active.is_empty());
        assert!(state.peak >= 2 && state.peak <= 3);
        let mut seen = HashSet::new();
        let mut next = [0usize; 5];
        for attempt in &state.attempts {
            let job = &attempt.claim().job;
            if !seen.insert(job.id.clone()) {
                assert_eq!(scenario, "worker-loss");
                assert_eq!(job.id, original.claim().job.id);
                assert_eq!(attempt.attempt_number().get(), 2);
                continue;
            }
            let lane = (0..5)
                .find(|&lane| job.effective_user == user(lane))
                .unwrap();
            assert_eq!(job.id, JobId::new(job_id(&partition, lane, next[lane]))?);
            next[lane] += 1;
        }
        assert_eq!(seen.len(), total);
    }
    for (_, deficit, funded, pending, head) in h.credits(&partition).await? {
        assert_eq!((deficit, funded, pending, head), (0, false, 0, None));
    }
    let fifo: Vec<(String,String,i64)> = sqlx::query_as(
        "SELECT effective_user,job_id,user_sequence FROM scheduler_jobs ORDER BY effective_user,user_sequence",
    ).fetch_all(&h.pool).await?;
    let mut expected_fifo = vec![];
    for (lane, count) in [2usize, 2, 5, 5, usize::from(scenario == "connection-loss")]
        .into_iter()
        .enumerate()
    {
        for sequence in 0..count {
            expected_fifo.push((
                user(lane).to_string(),
                job_id(&partition, lane, sequence),
                sequence as i64 + 1,
            ));
        }
    }
    assert_eq!(fifo, expected_fifo);
    let terminal: (i64,i64,i64,i64) = sqlx::query_as("SELECT count(*) FILTER (WHERE j.state='succeeded'),count(o.delivery_id),count(DISTINCT o.job_id),sum(j.previous_attempts)::bigint FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id)").fetch_one(&h.pool).await?;
    assert_eq!(
        terminal,
        (
            total as i64,
            total as i64,
            total as i64,
            (total + usize::from(scenario == "worker-loss")) as i64
        )
    );
    let retries: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='started_lease_retry'",
    )
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(retries, i64::from(scenario == "worker-loss"));
    println!(
        "concurrent_resilience scenario={scenario} jobs={total} capacity=3 fifo_preserved=true counters_exact=true terminal_outbox_once=true started_retry_audits={retries}"
    );
    Ok(())
}

async fn connection_fault(h: &Harness, partition: &PartitionKey) -> Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("resilience_interrupted_writer"),
        )
        .await?;
    let control = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("resilience_controller"),
        )
        .await?;
    let admission = PostgresAdmissionRepository::new(pool.clone());
    let input = NewJob {
        id: JobId::new(job_id(partition, 4, 0))?,
        partition: partition.clone(),
        effective_user: user(4),
        original_user: None,
        application_reference: ApplicationReferenceId::new("resilience-request")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1],
        },
        expires_at: SystemTime::now() + Duration::from_secs(7200),
    };
    let mut blocker = control.begin().await?;
    sqlx::query("SELECT FROM scheduler_partitions WHERE provider=$1 FOR UPDATE")
        .bind(partition.provider.as_str())
        .execute(&mut *blocker)
        .await?;
    let (result, terminated) = tokio::join!(
        admission.admit(&input),
        terminate_waiting(&control, "resilience_interrupted_writer")
    );
    terminated?;
    assert!(matches!(result, Err(AdmissionError::Unavailable { .. })));
    blocker.rollback().await?;
    assert_eq!(admission.admit(&input).await?, AdmissionOutcome::Accepted);
    assert_eq!(
        admission.admit(&input).await?,
        AdmissionOutcome::AlreadyPresent
    );
    let sequence: i64 = sqlx::query_scalar(
        "SELECT next_sequence FROM scheduler_user_queues WHERE effective_user=$1",
    )
    .bind(user(4).as_str())
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(sequence, 2);
    pool.close().await;
    Ok(())
}

async fn terminate_waiting(control: &PgPool, application: &str) -> Result<()> {
    loop {
        let pid: Option<i32> = sqlx::query_scalar(
            "SELECT a.pid FROM pg_stat_activity a WHERE a.application_name=$1 AND a.datid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND EXISTS(SELECT FROM pg_locks l WHERE l.pid=a.pid AND NOT l.granted) LIMIT 1",
        ).bind(application).fetch_optional(control).await?;
        if let Some(pid) = pid {
            assert!(
                sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
                    .bind(pid)
                    .fetch_one(control)
                    .await?
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn completion_fault(
    h: &Harness,
    original: &StartedAttempt,
    completion_pool: &PgPool,
    gate: &Notify,
    workers: &mut Workers,
) -> Result<()> {
    let control = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("resilience_completion_controller"),
        )
        .await?;
    let mut blocker = control.begin().await?;
    sqlx::query("SELECT FROM scheduler_capacity WHERE singleton=true FOR UPDATE")
        .execute(&mut *blocker)
        .await?;
    gate.notify_one();
    terminate_waiting(&control, "resilience_interrupted_completion").await?;
    let result = workers.join_next().await.expect("victim worker")?;
    assert!(matches!(
        result,
        Err(ClaimExecutionError::Success(
            SuccessCompletionError::Unavailable
        ))
    ));
    let retained: (String,Option<String>,i32,i64,Option<i64>,i64) = sqlx::query_as(
        "SELECT j.state,j.lease_token,j.previous_attempts,(SELECT count(*) FROM scheduler_outbox o WHERE o.job_id=j.job_id),q.head_sequence,q.pending_count FROM scheduler_jobs j JOIN scheduler_user_queues q USING(namespace,tenant,provider,effective_user) WHERE j.job_id=$1",
    ).bind(original.claim().job.id.as_str()).fetch_one(&control).await?;
    assert_eq!(
        retained,
        (
            "leased".into(),
            Some(original.claim().lease_token.as_str().to_owned()),
            1,
            0,
            Some(1),
            2
        )
    );
    blocker.rollback().await?;
    let event = SuccessEvent {
        event_type: EventType::new("job.succeeded")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1],
    };
    let repository = PostgresSuccessCompletionRepository::new(completion_pool.clone());
    let SuccessCompletionOutcome::Completed {
        delivery_id,
        transition_version,
    } = repository
        .complete_success(original, &event, OutboxLimits::new(16)?)
        .await?
    else {
        panic!("interrupted completion must commit once after reconnect");
    };
    // Discard the completing pool: subsequent outcomes must come from durable state.
    completion_pool.close().await;
    replay_completion(h, original, &event, (delivery_id, transition_version)).await?;
    let stored: (String,i32,i64) = sqlx::query_as(
        "SELECT j.state,j.previous_attempts,count(o.delivery_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.job_id=$1 GROUP BY j.state,j.previous_attempts",
    ).bind(original.claim().job.id.as_str()).fetch_one(&control).await?;
    assert_eq!(stored, ("succeeded".into(), 1, 1));
    println!(
        "concurrent_resilience observation=completion_reconnect unavailable_observed=true lease_retained=true handler_replays=0 terminal_replays=2 stable_delivery_version=true outbox=1"
    );
    control.close().await;
    Ok(())
}

async fn replay_completion(
    h: &Harness,
    original: &StartedAttempt,
    event: &SuccessEvent,
    receipt: CompletionReceipt,
) -> Result<()> {
    let replay_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            (*h.pool.connect_options())
                .clone()
                .application_name("resilience_completion_replay"),
        )
        .await?;
    let replay = PostgresSuccessCompletionRepository::new(replay_pool.clone());
    let (a, b) = tokio::join!(
        replay.complete_success(original, event, OutboxLimits::new(16)?),
        replay.complete_success(original, event, OutboxLimits::new(16)?),
    );
    let (delivery_id, transition_version) = receipt;
    let expected = SuccessCompletionOutcome::AlreadyCompleted {
        delivery_id,
        transition_version,
    };
    assert_eq!(a?, expected);
    assert_eq!(b?, expected);
    replay_pool.close().await;
    Ok(())
}
