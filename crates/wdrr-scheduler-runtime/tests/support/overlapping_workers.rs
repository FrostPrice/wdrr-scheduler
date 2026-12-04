//! Controlled overlapping handler futures. No production worker-pool API.
use super::validation::{Harness, Result, job_id, key, user};
use sqlx::PgPool;
use std::{
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::{
    ClaimExecutionError, ClaimExecutionOutcome, ClaimWorker, DispatchOutcome, WorkerDecisions,
};

#[derive(Default)]
struct Activity {
    current: AtomicUsize,
    maximum: AtomicUsize,
    calls: AtomicUsize,
}
struct ActiveGuard(Arc<Activity>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.current.fetch_sub(1, Ordering::SeqCst);
    }
}
struct Entered {
    lane: usize,
    id: JobId,
}
struct Handler {
    lane: usize,
    id: JobId,
    worker: WorkerId,
    activity: Arc<Activity>,
    entered: mpsc::UnboundedSender<Entered>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}
impl JobHandler for Handler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            assert_eq!(attempt.claim().job.id, self.id);
            assert_eq!(attempt.claim().worker, self.worker);
            assert_eq!(attempt.claim().job.effective_user, user(self.lane));
            assert_eq!(attempt.attempt_number().get(), 1);
            let gate = self
                .release
                .lock()
                .unwrap()
                .take()
                .expect("one handler call per claim");
            let count = self.activity.current.fetch_add(1, Ordering::SeqCst) + 1;
            self.activity.maximum.fetch_max(count, Ordering::SeqCst);
            self.activity.calls.fetch_add(1, Ordering::SeqCst);
            let _active = ActiveGuard(self.activity.clone());
            assert!(count <= 3);
            self.entered
                .send(Entered {
                    lane: self.lane,
                    id: self.id.clone(),
                })
                .expect("controller must remain alive");
            gate.await.expect("controller must release the handler");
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
        Err(ErrorCode::new("unexpected-fixture-failure").unwrap())
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<CompletionEvent, ErrorCode> {
        Err(ErrorCode::new("unexpected-fixture-cancellation").unwrap())
    }
    fn retry_delay(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> std::result::Result<Duration, ErrorCode> {
        Err(ErrorCode::new("unexpected-fixture-retry").unwrap())
    }
}
struct Completed {
    lane: usize,
    id: JobId,
    outcome: ClaimExecutionOutcome,
}
type Tasks = JoinSet<std::result::Result<Completed, ClaimExecutionError>>;

fn spawn(
    tasks: &mut Tasks,
    pool: &PgPool,
    claim: Box<ClaimedJob>,
    timing: ExecutionTiming,
    entered: mpsc::UnboundedSender<Entered>,
    activity: Arc<Activity>,
    lane: usize,
) -> oneshot::Sender<()> {
    let pool = pool.clone();
    let (release, gate) = oneshot::channel();
    tasks.spawn(async move {
        let start = PostgresAttemptStartRepository::new(pool.clone());
        let decline = PostgresDeclineRepository::new(pool.clone());
        let terminal = PostgresTerminalCompletionRepository::new(pool.clone());
        let retry = PostgresRetryRepository::new(pool);
        let id = claim.job.id.clone();
        let handler = Handler {
            lane,
            id: id.clone(),
            worker: claim.worker.clone(),
            activity,
            entered,
            release: Mutex::new(Some(gate)),
        };
        let worker = ClaimWorker {
            start: &start,
            decline: &decline,
            success: &terminal,
            failure: &terminal,
            retry: &retry,
            cancellation: &terminal,
            handler: &handler,
            decisions: &Decisions,
            timing,
            retry_policy: RetryPolicy::new(2).unwrap(),
            outbox_limits: OutboxLimits::new(16).unwrap(),
        };
        let outcome = worker.execute(&claim).await?;
        Ok(Completed { lane, id, outcome })
    });
    release
}
async fn entered(
    rx: &mut mpsc::UnboundedReceiver<Entered>,
    tasks: &mut Tasks,
    lane: usize,
    id: &JobId,
) -> Result<()> {
    tokio::select! {
        event=rx.recv()=>{let event=event.expect("handler should enter");assert_eq!(event.lane,lane);assert_eq!(&event.id,id);Ok(())},
        result=tasks.join_next()=>{let result=result.expect("worker exists")??;panic!("worker finished before release: {:?}",result.outcome);},
    }
}
async fn complete_one(
    tasks: &mut Tasks,
    gates: &mut [Option<oneshot::Sender<()>>],
    lane: usize,
    expected: &JobId,
) -> Result<()> {
    gates[lane]
        .take()
        .expect("handler gate exists")
        .send(())
        .expect("handler is still gated");
    let result = tasks
        .join_next()
        .await
        .expect("released worker must finish")??;
    assert_eq!(result.lane, lane);
    assert_eq!(&result.id, expected);
    assert!(matches!(
        result.outcome,
        ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
    ));
    Ok(())
}
async fn snapshot(
    h: &Harness,
    partition: &PartitionKey,
    activity: &Activity,
    pending: i64,
    leased: i32,
) -> Result<()> {
    h.counters(partition).await?;
    let stored: (i64, i32, i32) = sqlx::query_as(
        "SELECT pending_count,in_flight,unstarted FROM scheduler_partitions WHERE provider=$1",
    )
    .bind(partition.provider.as_str())
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(stored, (pending, leased, 0));
    assert_eq!(activity.current.load(Ordering::SeqCst), leased as usize);
    let duplicated:i64=sqlx::query_scalar("SELECT count(*) FROM (SELECT effective_user FROM scheduler_jobs WHERE provider=$1 AND state='leased' GROUP BY effective_user HAVING count(*)>1) duplicate_heads").bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
    assert_eq!(duplicated, 0);
    let inconsistent: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_user_queues q WHERE q.provider=$1 AND (q.pending_count <> (SELECT count(*) FROM scheduler_jobs j WHERE j.namespace=q.namespace AND j.tenant=q.tenant AND j.provider=q.provider AND j.effective_user=q.effective_user AND j.state IN ('pending','leased','retry_wait')) OR q.head_sequence IS DISTINCT FROM (SELECT min(j.user_sequence) FROM scheduler_jobs j WHERE j.namespace=q.namespace AND j.tenant=q.tenant AND j.provider=q.provider AND j.effective_user=q.effective_user AND j.state IN ('pending','leased','retry_wait')))",
    ).bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
    assert_eq!(
        inconsistent, 0,
        "queue counters and FIFO heads must match active jobs"
    );
    Ok(())
}

pub async fn run() -> Result<()> {
    let h = Harness::new().await?;
    for (round, completion_order) in [[2usize, 1, 0], [1, 2, 0]].into_iter().enumerate() {
        let partition = key(&format!("overlap-{round}"));
        let owner = CoordinatorId::new(format!("overlap-owner-{round}"))?;
        h.provision(&partition, 3, "provider", 1, 1).await?;
        for (lane, weight) in [3, 2, 1].into_iter().enumerate() {
            h.admit_queue(&partition, lane, weight, &[1, 1]).await?;
        }
        h.admit_queue(&partition, 3, 1, &[1]).await?;
        let timing = ExecutionTiming::new(
            Duration::from_secs(30),
            Duration::from_secs(60),
            Duration::from_secs(120),
        )?;
        let mut dispatch = h.dispatch(&partition, &owner, 1, 3);
        dispatch.timing = timing;
        dispatch.handoff = HandoffLimits::new(
            3,
            Duration::from_secs(5),
            Duration::from_millis(1),
            ProviderLimits::new(Duration::from_micros(1), 3)?,
            timing,
        )?;
        let activity = Arc::new(Activity::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tasks = Tasks::new();
        let mut gates: Vec<Option<oneshot::Sender<()>>> = (0..4).map(|_| None).collect();
        let mut pending = 7;
        let mut completion_trace = vec![];
        for (lane, gate) in gates.iter_mut().enumerate().take(3) {
            let worker = WorkerId::new(format!("worker-{lane}"))?;
            let claim = h.next_for(&dispatch, &worker).await?;
            assert_eq!(claim.job.effective_user, user(lane));
            let expected = JobId::new(job_id(&partition, lane, 0))?;
            assert_eq!(claim.job.id, expected);
            *gate = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                lane,
            ));
            entered(&mut rx, &mut tasks, lane, &expected).await?;
        }
        snapshot(&h, &partition, &activity, pending, 3).await?;
        let mut saturated = false;
        for _ in 0..8 {
            match dispatch.dispatch_once(&h.worker, &h.token()).await? {
                DispatchOutcome::Continue => {}
                DispatchOutcome::CapacityUnavailable => {
                    saturated = true;
                    break;
                }
                other => panic!("provider ceiling must hold: {other:?}"),
            }
        }
        assert!(saturated);
        snapshot(&h, &partition, &activity, pending, 3).await?;
        let first = completion_order[0];
        complete_one(
            &mut tasks,
            &mut gates,
            first,
            &JobId::new(job_id(&partition, first, 0))?,
        )
        .await?;
        pending -= 1;
        completion_trace.push(first);
        snapshot(&h, &partition, &activity, pending, 2).await?;
        // The fourth user progresses while two earlier handlers stay gated.
        let worker = WorkerId::new("worker-3")?;
        let claim = h.next_for(&dispatch, &worker).await?;
        assert_eq!(claim.job.effective_user, user(3));
        let fourth = JobId::new(job_id(&partition, 3, 0))?;
        assert_eq!(claim.job.id, fourth);
        gates[3] = Some(spawn(
            &mut tasks,
            &h.pool,
            claim,
            timing,
            tx.clone(),
            activity.clone(),
            3,
        ));
        entered(&mut rx, &mut tasks, 3, &fourth).await?;
        snapshot(&h, &partition, &activity, pending, 3).await?;
        complete_one(&mut tasks, &mut gates, 3, &fourth).await?;
        pending -= 1;
        completion_trace.push(3);
        for &lane in &completion_order[1..] {
            complete_one(
                &mut tasks,
                &mut gates,
                lane,
                &JobId::new(job_id(&partition, lane, 0))?,
            )
            .await?;
            pending -= 1;
            completion_trace.push(lane);
        }
        assert_eq!(
            completion_trace,
            vec![
                completion_order[0],
                3,
                completion_order[1],
                completion_order[2]
            ]
        );
        assert_ne!(completion_trace, vec![0, 1, 2, 3]);
        assert!(tasks.is_empty());
        snapshot(&h, &partition, &activity, 3, 0).await?;
        let queues = h.credits(&partition).await?;
        for (lane, q) in queues.iter().enumerate() {
            if lane < 3 {
                assert_eq!((q.3, q.4), (1, Some(2)));
            } else {
                assert_eq!((q.3, q.4), (0, None));
            }
        }
        // Finish each remaining FIFO head through ClaimWorker too.
        for _ in 0..3 {
            let claim = h
                .next_for(&dispatch, &WorkerId::new("worker-tail")?)
                .await?;
            let lane = (0..3)
                .find(|&lane| claim.job.effective_user == user(lane))
                .expect("only successors remain");
            let expected = JobId::new(job_id(&partition, lane, 1))?;
            assert_eq!(claim.job.id, expected);
            gates[lane] = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                lane,
            ));
            entered(&mut rx, &mut tasks, lane, &expected).await?;
            complete_one(&mut tasks, &mut gates, lane, &expected).await?;
            pending -= 1;
        }
        assert_eq!(pending, 0);
        assert!(tasks.is_empty());
        snapshot(&h, &partition, &activity, 0, 0).await?;
        assert_eq!(activity.maximum.load(Ordering::SeqCst), 3);
        assert_eq!(activity.calls.load(Ordering::SeqCst), 7);
        let terminal:(i64,i64,i32)=sqlx::query_as("SELECT count(*) FILTER (WHERE j.state='succeeded'),count(o.delivery_id),max(j.previous_attempts) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.provider=$1").bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
        assert_eq!(terminal, (7, 7, 1));
        println!(
            "durable_dispatch scenario=overlapping_workers round={round} first_wave_claim_users=[0,1,2,3] completion_prefix={completion_trace:?} claims=7 peak_handlers=3 capacity_ceiling=3 fifo_preserved=true outbox=7"
        );
    }
    Ok(())
}

/// Admissions and completion overlap while another started handler stays gated.
/// No assertion depends on which competing transaction acquires a lock first.
pub async fn concurrent_admission() -> Result<()> {
    let h = Harness::new().await?;
    for budget in [1, 4] {
        let partition = key(&format!("concurrent-admission-{budget}"));
        let owner = CoordinatorId::new(format!("concurrent-owner-{budget}"))?;
        h.provision(&partition, 3, "provider", 1, 1).await?;
        for lane in [3, 0, 1] {
            h.admit_queue(&partition, lane, 1, &[1]).await?;
        }
        let timing = ExecutionTiming::new(
            Duration::from_secs(30),
            Duration::from_secs(60),
            Duration::from_secs(120),
        )?;
        let mut dispatch = h.dispatch(&partition, &owner, budget, 3);
        dispatch.timing = timing;
        dispatch.handoff = HandoffLimits::new(
            3,
            Duration::from_secs(5),
            Duration::from_millis(1),
            ProviderLimits::new(Duration::from_micros(1), 3)?,
            timing,
        )?;
        let activity = Arc::new(Activity::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tasks = Tasks::new();
        let mut gates: Vec<Option<oneshot::Sender<()>>> = (0..4).map(|_| None).collect();
        // Establish a genuinely empty queue through normal worker completion.
        for lane in [3, 0, 1] {
            let claim = h
                .next_for(&dispatch, &WorkerId::new(format!("initial-{lane}"))?)
                .await?;
            let expected = JobId::new(job_id(&partition, lane, 0))?;
            assert_eq!(claim.job.id, expected);
            gates[lane] = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                lane,
            ));
            entered(&mut rx, &mut tasks, lane, &expected).await?;
            if lane == 3 {
                complete_one(&mut tasks, &mut gates, lane, &expected).await?;
            }
        }
        snapshot(&h, &partition, &activity, 2, 2).await?;
        let empty: (i64, Option<i64>, i64, bool) = sqlx::query_as(
            "SELECT pending_count,head_sequence,deficit,visit_funded FROM scheduler_user_queues WHERE provider=$1 AND effective_user=$2",
        ).bind(partition.provider.as_str()).bind(user(3).as_str()).fetch_one(&h.pool).await?;
        assert_eq!(empty, (0, None, 0, false));

        // Poll independent producers and the real completion together. User 0's
        // handler remains gated throughout, so its new jobs must stay behind it.
        let completed = JobId::new(job_id(&partition, 1, 0))?;
        let (behind_lease, new_user, reactivated, completion) = tokio::join!(
            h.admit_queue_from(&partition, 0, &[2, 1], 1),
            h.admit_queue_from(&partition, 2, &[1, 2], 0),
            h.admit_queue_from(&partition, 3, &[2, 1], 1),
            complete_one(&mut tasks, &mut gates, 1, &completed),
        );
        behind_lease?;
        new_user?;
        reactivated?;
        completion?;
        snapshot(&h, &partition, &activity, 7, 1).await?;
        for (lane, count) in [(0, 3), (1, 1), (2, 2), (3, 3)] {
            let jobs: Vec<(String, i64)> = sqlx::query_as(
                "SELECT job_id,user_sequence FROM scheduler_jobs WHERE provider=$1 AND effective_user=$2 ORDER BY user_sequence",
            ).bind(partition.provider.as_str()).bind(user(lane).as_str()).fetch_all(&h.pool).await?;
            let expected: Vec<_> = (0..count)
                .map(|sequence| (job_id(&partition, lane, sequence), sequence as i64 + 1))
                .collect();
            assert_eq!(jobs, expected, "admission must continue FIFO sequences");
        }
        let queues: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
            "SELECT effective_user,pending_count,head_sequence FROM scheduler_user_queues WHERE provider=$1 ORDER BY effective_user",
        ).bind(partition.provider.as_str()).fetch_all(&h.pool).await?;
        assert_eq!(
            queues,
            vec![
                (user(0).to_string(), 3, Some(1)),
                (user(1).to_string(), 0, None),
                (user(2).to_string(), 2, Some(1)),
                (user(3).to_string(), 2, Some(2)),
            ]
        );

        // Both other users start while user 0 still owns its original lease.
        let mut next = [0usize, 1, 0, 1];
        let mut active = vec![];
        for _ in 0..2 {
            let claim = h.next_for(&dispatch, &WorkerId::new("new-demand")?).await?;
            let lane = [2, 3]
                .into_iter()
                .find(|&lane| claim.job.effective_user == user(lane))
                .expect("leased user must not overtake its head");
            assert!(!active.contains(&lane));
            let expected = JobId::new(job_id(&partition, lane, next[lane]))?;
            assert_eq!(claim.job.id, expected);
            gates[lane] = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                lane,
            ));
            entered(&mut rx, &mut tasks, lane, &expected).await?;
            active.push(lane);
        }
        snapshot(&h, &partition, &activity, 7, 3).await?;
        // Every FIFO head is leased. A bounded scan can keep returning
        // Continue without reaching a capacity refusal; neither permits a claim.
        for _ in 0..16 {
            match dispatch.dispatch_once(&h.worker, &h.token()).await? {
                DispatchOutcome::Continue | DispatchOutcome::CapacityUnavailable => {}
                other => panic!("leased heads must prevent another claim: {other:?}"),
            }
        }
        snapshot(&h, &partition, &activity, 7, 3).await?;
        for lane in active.into_iter().rev() {
            complete_one(
                &mut tasks,
                &mut gates,
                lane,
                &JobId::new(job_id(&partition, lane, next[lane]))?,
            )
            .await?;
            next[lane] += 1;
        }
        snapshot(&h, &partition, &activity, 5, 1).await?;
        for pending in [4, 3] {
            let claim = h.next_for(&dispatch, &WorkerId::new("other-tail")?).await?;
            let lane = [2, 3]
                .into_iter()
                .find(|&lane| claim.job.effective_user == user(lane))
                .expect("user 0 remains leased");
            let expected = JobId::new(job_id(&partition, lane, next[lane]))?;
            assert_eq!(claim.job.id, expected);
            gates[lane] = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                lane,
            ));
            entered(&mut rx, &mut tasks, lane, &expected).await?;
            complete_one(&mut tasks, &mut gates, lane, &expected).await?;
            next[lane] += 1;
            snapshot(&h, &partition, &activity, pending, 1).await?;
        }
        assert_eq!((next[2], next[3]), (2, 3));
        complete_one(
            &mut tasks,
            &mut gates,
            0,
            &JobId::new(job_id(&partition, 0, 0))?,
        )
        .await?;
        snapshot(&h, &partition, &activity, 2, 0).await?;
        for sequence in [1, 2] {
            let claim = h
                .next_for(&dispatch, &WorkerId::new("leased-tail")?)
                .await?;
            let expected = JobId::new(job_id(&partition, 0, sequence))?;
            assert_eq!(claim.job.id, expected);
            gates[0] = Some(spawn(
                &mut tasks,
                &h.pool,
                claim,
                timing,
                tx.clone(),
                activity.clone(),
                0,
            ));
            entered(&mut rx, &mut tasks, 0, &expected).await?;
            complete_one(&mut tasks, &mut gates, 0, &expected).await?;
        }
        snapshot(&h, &partition, &activity, 0, 0).await?;
        assert!(tasks.is_empty());
        assert_eq!(activity.calls.load(Ordering::SeqCst), 9);
        assert_eq!(activity.maximum.load(Ordering::SeqCst), 3);
        for (_, deficit, funded, pending, head) in h.credits(&partition).await? {
            assert_eq!((deficit, funded, pending, head), (0, false, 0, None));
        }
        let terminal: (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE j.state='succeeded' AND j.previous_attempts=1),count(o.delivery_id),count(DISTINCT o.job_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.provider=$1",
        ).bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
        assert_eq!(terminal, (9, 9, 9));
        println!(
            "durable_dispatch scenario=concurrent_admission budget={budget} claims=9 peak_handlers=3 admissions_during_started_lease=6 new_user=true empty_queue_reactivated=true completion_race=true fifo_preserved=true outbox=9"
        );
    }
    Ok(())
}

pub async fn same_queue_completion() -> Result<()> {
    let h = Harness::new().await?;
    for budget in [1, 4] {
        for order in ["admit-first", "complete-first", "concurrent"] {
            let partition = key(&format!("same-queue-{budget}-{order}"));
            let owner = CoordinatorId::new(format!("same-queue-owner-{budget}-{order}"))?;
            h.provision(&partition, 3, "provider", 1, 1).await?;
            h.admit_queue(&partition, 0, 3, &[1]).await?;
            h.admit_queue(&partition, 1, 1, &[1]).await?;
            let timing = ExecutionTiming::new(
                Duration::from_secs(30),
                Duration::from_secs(60),
                Duration::from_secs(120),
            )?;
            let mut dispatch = h.dispatch(&partition, &owner, budget, 3);
            dispatch.timing = timing;
            dispatch.handoff = HandoffLimits::new(
                3,
                Duration::from_secs(5),
                Duration::from_millis(1),
                ProviderLimits::new(Duration::from_micros(1), 3)?,
                timing,
            )?;
            let activity = Arc::new(Activity::default());
            let (tx, mut rx) = mpsc::unbounded_channel();
            let mut tasks = Tasks::new();
            let mut gates = vec![None, None];
            for lane in [0, 1] {
                let claim = h
                    .next_for(&dispatch, &WorkerId::new(format!("boundary-{lane}"))?)
                    .await?;
                let expected = JobId::new(job_id(&partition, lane, 0))?;
                assert_eq!(claim.job.id, expected);
                gates[lane] = Some(spawn(
                    &mut tasks,
                    &h.pool,
                    claim,
                    timing,
                    tx.clone(),
                    activity.clone(),
                    lane,
                ));
                entered(&mut rx, &mut tasks, lane, &expected).await?;
            }
            snapshot(&h, &partition, &activity, 2, 2).await?;
            for sequence in 0..3 {
                let current = JobId::new(job_id(&partition, 0, sequence))?;
                match order {
                    "admit-first" => {
                        h.admit_queue_from(&partition, 0, &[1], sequence + 1)
                            .await?;
                        snapshot(&h, &partition, &activity, 3, 2).await?;
                        complete_one(&mut tasks, &mut gates, 0, &current).await?;
                    }
                    "complete-first" => {
                        complete_one(&mut tasks, &mut gates, 0, &current).await?;
                        snapshot(&h, &partition, &activity, 1, 1).await?;
                        let empty: (i64, Option<i64>, i64, bool) = sqlx::query_as(
                            "SELECT pending_count,head_sequence,deficit,visit_funded FROM scheduler_user_queues WHERE provider=$1 AND effective_user=$2",
                        ).bind(partition.provider.as_str()).bind(user(0).as_str()).fetch_one(&h.pool).await?;
                        assert_eq!(empty, (0, None, 0, false));
                        h.admit_queue_from(&partition, 0, &[1], sequence + 1)
                            .await?;
                    }
                    "concurrent" => {
                        let (admission, completion) = tokio::join!(
                            h.admit_queue_from(&partition, 0, &[1], sequence + 1),
                            complete_one(&mut tasks, &mut gates, 0, &current),
                        );
                        admission?;
                        completion?;
                    }
                    _ => unreachable!(),
                }
                snapshot(&h, &partition, &activity, 2, 1).await?;
                let queue: (i64, Option<i64>, i64, i32) = sqlx::query_as(
                    "SELECT pending_count,head_sequence,next_sequence,weight FROM scheduler_user_queues WHERE provider=$1 AND effective_user=$2",
                ).bind(partition.provider.as_str()).bind(user(0).as_str()).fetch_one(&h.pool).await?;
                assert_eq!(
                    queue,
                    (1, Some(sequence as i64 + 2), sequence as i64 + 3, 3)
                );
                let claim = h
                    .next_for(&dispatch, &WorkerId::new("boundary-successor")?)
                    .await?;
                let expected = JobId::new(job_id(&partition, 0, sequence + 1))?;
                assert_eq!(claim.job.id, expected);
                gates[0] = Some(spawn(
                    &mut tasks,
                    &h.pool,
                    claim,
                    timing,
                    tx.clone(),
                    activity.clone(),
                    0,
                ));
                entered(&mut rx, &mut tasks, 0, &expected).await?;
                snapshot(&h, &partition, &activity, 2, 2).await?;
            }
            complete_one(
                &mut tasks,
                &mut gates,
                0,
                &JobId::new(job_id(&partition, 0, 3))?,
            )
            .await?;
            complete_one(
                &mut tasks,
                &mut gates,
                1,
                &JobId::new(job_id(&partition, 1, 0))?,
            )
            .await?;
            snapshot(&h, &partition, &activity, 0, 0).await?;
            assert!(tasks.is_empty());
            assert_eq!(activity.calls.load(Ordering::SeqCst), 5);
            assert_eq!(activity.maximum.load(Ordering::SeqCst), 2);
            for (_, deficit, funded, pending, head) in h.credits(&partition).await? {
                assert_eq!((deficit, funded, pending, head), (0, false, 0, None));
            }
            let jobs: Vec<(String, i64)> = sqlx::query_as(
                "SELECT job_id,user_sequence FROM scheduler_jobs WHERE provider=$1 AND effective_user=$2 ORDER BY user_sequence",
            ).bind(partition.provider.as_str()).bind(user(0).as_str()).fetch_all(&h.pool).await?;
            assert_eq!(
                jobs,
                (0..4)
                    .map(|sequence| (job_id(&partition, 0, sequence), sequence as i64 + 1))
                    .collect::<Vec<_>>()
            );
            let terminal: (i64, i64, i64) = sqlx::query_as(
                "SELECT count(*) FILTER (WHERE j.state='succeeded' AND j.previous_attempts=1),count(o.delivery_id),count(DISTINCT o.job_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.provider=$1",
            ).bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
            assert_eq!(terminal, (5, 5, 5));
            println!(
                "durable_dispatch scenario=same_queue_completion budget={budget} order={order} boundaries=3 claims=5 peak_handlers=2 fifo_preserved=true weight_preserved=true outbox=5"
            );
        }
    }
    Ok(())
}
