//! Durable integration against an independent finite-FIFO arithmetic oracle.
#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
#[path = "support/dispatch_validation.rs"]
mod validation;
use std::{
    collections::VecDeque,
    num::NonZeroU16,
    time::{Duration, Instant},
};
use validation::{Harness, Result, job_id, key, user};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::DispatchOutcome;

struct Queue {
    weight: u32,
    costs: VecDeque<u32>,
    deficit: u64,
    funded: bool,
    served: usize,
}
struct Oracle {
    queues: Vec<Queue>,
    cursor: usize,
}
impl Oracle {
    fn new(weights: &[u32], costs: &[Vec<u32>]) -> Self {
        Self {
            queues: weights
                .iter()
                .zip(costs)
                .map(|(&weight, costs)| Queue {
                    weight,
                    costs: costs.iter().copied().collect(),
                    deficit: 0,
                    funded: false,
                    served: 0,
                })
                .collect(),
            cursor: 0,
        }
    }
    fn next(&mut self) -> Option<(usize, usize, u32)> {
        if self.queues.iter().all(|q| q.costs.is_empty()) {
            return None;
        }
        for _ in 0..32 {
            let index = self.cursor;
            let count = self.queues.len();
            let q = &mut self.queues[index];
            let Some(cost) = q.costs.front().copied() else {
                q.deficit = 0;
                q.funded = false;
                self.cursor = (index + 1) % count;
                continue;
            };
            if !q.funded {
                q.deficit = (q.deficit + u64::from(q.weight)).min(12);
                q.funded = true;
            }
            if q.deficit < u64::from(cost) {
                q.funded = false;
                self.cursor = (index + 1) % count;
                continue;
            }
            q.deficit -= u64::from(cost);
            q.costs.pop_front();
            let sequence = q.served;
            q.served += 1;
            if q.costs
                .front()
                .is_none_or(|&next| q.deficit < u64::from(next))
            {
                q.funded = false;
                self.cursor = (index + 1) % count;
            }
            // The comparison completes the current head before its next dispatch.
            if q.costs.is_empty() {
                q.deficit = 0;
                q.funded = false;
            }
            return Some((index, sequence, cost));
        }
        panic!("oracle did not progress within bounded small-ring visits")
    }
}
fn report(case: usize, budget: u16, name: &str, values: &mut [u128]) {
    assert!(!values.is_empty());
    values.sort_unstable();
    let at = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    println!(
        "durable_dispatch case={case} budget={budget} operation={name} samples={} p50_us={} p95_us={} p99_us={} max_us={}",
        values.len(),
        at(50),
        at(95),
        at(99),
        values.last().unwrap()
    );
}
#[test]
fn independent_oracle_has_hand_checked_weighted_and_over_cost_prefixes() {
    let mut weighted = Oracle::new(&[2, 1], &[vec![1; 8], vec![1; 8]]);
    assert_eq!(
        (0..9)
            .map(|_| weighted.next().unwrap().0)
            .collect::<Vec<_>>(),
        [0, 0, 1, 0, 0, 1, 0, 0, 1]
    );
    let mut costs = Oracle::new(&[1, 1], &[vec![3; 8], vec![1; 16]]);
    assert_eq!(
        (0..7).map(|_| costs.next().unwrap().0).collect::<Vec<_>>(),
        [1, 1, 0, 1, 1, 1, 0]
    );
}

#[tokio::test]
#[ignore = "requires Docker or dedicated WDRR_TEST_DATABASE_URL"]
async fn durable_weighted_claims_match_oracle_across_costs_and_scan_budgets() -> Result<()> {
    let count = match std::env::var("WDRR_DISPATCH_VALIDATION_JOBS_PER_QUEUE") {
        Ok(v) => v.parse::<usize>()?,
        Err(std::env::VarError::NotPresent) => 12,
        Err(e) => return Err(e.into()),
    };
    if !(4..=128).contains(&count) {
        return Err(std::io::Error::other("jobs per queue must be in 4..=128").into());
    }
    tokio::time::timeout(Duration::from_secs(120), validate_matrix(count)).await??;
    Ok(())
}

async fn validate_matrix(count: usize) -> Result<()> {
    let h = Harness::new().await?;
    let profiles = [
        (vec![2, 1], vec![vec![1], vec![1]]),
        (vec![1, 1], vec![vec![3], vec![1]]),
        (vec![3, 2, 1], vec![vec![1, 3], vec![2, 1], vec![4, 1]]),
    ];
    for (case, (weights, patterns)) in profiles.iter().enumerate() {
        for budget in [1, 4] {
            let partition = key(&format!("case-{case}-budget-{budget}"));
            let owner = CoordinatorId::new(format!("owner-{case}-{budget}"))?;
            h.provision(&partition, 2, "provider", 1, 1).await?;
            let costs: Vec<Vec<u32>> = patterns
                .iter()
                .map(|pattern| (0..count).map(|i| pattern[i % pattern.len()]).collect())
                .collect();
            for (index, costs) in costs.iter().enumerate() {
                h.admit_queue(&partition, index, weights[index], costs)
                    .await?;
            }
            let dispatch = h.dispatch(&partition, &owner, budget, 2);
            let mut oracle = Oracle::new(weights, &costs);
            let mut attempts = vec![];
            let mut claims = vec![];
            let mut searches = vec![];
            let mut starts = vec![];
            let mut completions = vec![];
            let mut continuations = 0;
            let mut trace = vec![];
            let workflow = Instant::now();
            while let Some((index, sequence, cost)) = oracle.next() {
                let search = Instant::now();
                let mut selected = None;
                for _ in 0..32 {
                    let started = Instant::now();
                    let outcome = dispatch.dispatch_once(&h.worker, &h.token()).await?;
                    let elapsed = started.elapsed().as_micros();
                    attempts.push(elapsed);
                    match outcome {
                        DispatchOutcome::Claimed(c) => {
                            claims.push(elapsed);
                            selected = Some(c);
                            break;
                        }
                        DispatchOutcome::Continue => continuations += 1,
                        other => panic!("ready oracle fixture returned {other:?}"),
                    }
                }
                let claim = selected.expect("bounded dispatcher must progress");
                searches.push(search.elapsed().as_micros());
                assert_eq!(claim.job.id.as_str(), job_id(&partition, index, sequence));
                assert_eq!(claim.job.cost.get(), cost);
                assert_eq!(claim.previous_attempts, 0);
                trace.push(index);
                let started = Instant::now();
                let attempt = h.started(&claim).await?;
                starts.push(started.elapsed().as_micros());
                let started = Instant::now();
                h.complete(&attempt).await?;
                completions.push(started.elapsed().as_micros());
                let queues = h.credits(&partition).await?;
                assert_eq!(queues.len(), oracle.queues.len());
                for (queue_index, (actual, expected)) in
                    queues.iter().zip(&oracle.queues).enumerate()
                {
                    assert_eq!(actual.0.as_str(), user(queue_index).as_str());
                    assert_eq!(
                        actual.1 as u64, expected.deficit,
                        "deficit mismatch case={case} budget={budget}"
                    );
                    assert_eq!(actual.2, expected.funded, "funded visit mismatch");
                    assert_eq!(actual.3 as usize, expected.costs.len());
                    assert_eq!(
                        actual.4,
                        (!expected.costs.is_empty()).then_some(expected.served as i64 + 1)
                    );
                }
                h.counters(&partition).await?;
            }
            let elapsed = workflow.elapsed().as_micros();
            assert_eq!(trace.len(), weights.len() * count);
            if case == 0 {
                assert_eq!(&trace[..6], &[0, 0, 1, 0, 0, 1]);
            }
            if case == 1 && budget == 1 {
                assert!(continuations > 0);
            }
            assert_eq!(
                dispatch.dispatch_once(&h.worker, &h.token()).await?,
                DispatchOutcome::NoActiveQueue
            );
            let terminal:(i64,i64)=sqlx::query_as("SELECT count(*) FILTER (WHERE j.state='succeeded'),count(o.delivery_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.provider=$1").bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
            assert_eq!(terminal, (trace.len() as i64, trace.len() as i64));
            report(case, budget, "dispatch_opportunity", &mut attempts);
            report(case, budget, "claimed_opportunity", &mut claims);
            report(case, budget, "claim_search", &mut searches);
            report(case, budget, "attempt_start", &mut starts);
            report(case, budget, "completion", &mut completions);
            println!(
                "durable_dispatch case={case} budget={budget} queues={} jobs_per_queue={count} claims={} continuations={continuations} workflow_us={elapsed} rate_us=1 max_in_flight=2",
                weights.len(),
                trace.len()
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or dedicated WDRR_TEST_DATABASE_URL"]
async fn held_retry_and_leased_heads_preserve_credit_and_do_not_hide_ready_users() -> Result<()> {
    let h = Harness::new().await?;
    let partition = key("blockers");
    let owner = CoordinatorId::new("owner")?;
    h.provision(&partition, 2, "provider", 1, 1).await?;
    for index in 0..3 {
        h.admit_queue(
            &partition,
            index,
            match index {
                0 => 2,
                1 => 3,
                _ => 1,
            },
            &[1, 1],
        )
        .await?;
    }
    let dispatch = h.dispatch(&partition, &owner, 1, 2);
    let retry_claim = h.next(&dispatch).await?;
    assert_eq!(retry_claim.job.effective_user, user(0));
    let retry = h.started(&retry_claim).await?;
    assert_eq!(
        h.retry
            .schedule_retry(&retry, RetryPolicy::new(2)?, Duration::from_secs(3600))
            .await?,
        RetryOutcome::Scheduled
    );
    h.hold(&partition, 1, true).await?;
    let leased = h.next(&dispatch).await?;
    assert_eq!(leased.job.effective_user, user(2));
    let frozen = h.credits(&partition).await?;
    for _ in 0..6 {
        assert_eq!(
            dispatch.dispatch_once(&h.worker, &h.token()).await?,
            DispatchOutcome::Continue
        );
    }
    assert_eq!(h.credits(&partition).await?, frozen);
    h.hold(&partition, 1, false).await?;
    let released = h.next(&dispatch).await?;
    assert_eq!(released.job.effective_user, user(1));
    h.admit_queue(&partition, 3, 1, &[1]).await?;
    // Preparation may continue past blocked heads before the ready candidate.
    let mut refused = false;
    for _ in 0..8 {
        match dispatch.dispatch_once(&h.worker, &h.token()).await? {
            DispatchOutcome::Continue => {}
            DispatchOutcome::CapacityUnavailable => {
                refused = true;
                break;
            }
            other => panic!("unexpected saturation result: {other:?}"),
        }
    }
    assert!(refused);
    let blocked = h.credits(&partition).await?;
    assert_eq!(
        (blocked[0].1, blocked[0].2),
        (1, false),
        "future retry must preserve earned residual credit"
    );
    assert_eq!(
        (blocked[1].1, blocked[1].2),
        (2, false),
        "leased head must preserve residual credit while ending its visit"
    );
    let credit = blocked.last().unwrap().clone();
    assert_eq!((credit.1, credit.2, credit.3), (1, true, 1));
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::CapacityUnavailable
    );
    assert_eq!(h.credits(&partition).await?.pop().unwrap(), credit);
    assert_eq!(
        h.decline.decline(&leased).await?,
        DeclineOutcome::Declined {
            truncated_credit: 0
        }
    );
    let next = h.next(&dispatch).await?;
    assert_eq!(next.job.effective_user, user(3));
    h.counters(&partition).await?;
    println!(
        "durable_dispatch scenario=blockers frozen_credit=true capacity_refused_without_debit=true ready_progress=true"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or dedicated WDRR_TEST_DATABASE_URL"]
async fn competing_coordinators_fence_scheduling_but_preserve_live_job_completion() -> Result<()> {
    let h = Harness::new().await?;
    let partition = key("takeover");
    let a = CoordinatorId::new("owner-a")?;
    let b = CoordinatorId::new("owner-b")?;
    h.provision(&partition, 1, "provider", 3_600_000_000, 1)
        .await?;
    for index in 0..2 {
        h.admit_queue(&partition, index, 1, &[1]).await?;
    }
    let first = h.dispatch(&partition, &a, 1, 1);
    let second = h.dispatch(&partition, &b, 1, 1);
    let ta = h.token();
    let tb = h.token();
    let (left, right) = tokio::join!(
        first.dispatch_once(&h.worker, &ta),
        second.dispatch_once(&h.worker, &tb)
    );
    let outcomes = [left?, right?];
    let initial_claims = outcomes
        .iter()
        .filter(|o| matches!(o, DispatchOutcome::Claimed(_)))
        .count();
    assert!(
        initial_claims <= 1,
        "competing coordinators cannot both claim"
    );
    let stored_owner: String =
        sqlx::query_scalar("SELECT coordinator_owner FROM scheduler_partitions WHERE provider=$1")
            .bind(partition.provider.as_str())
            .fetch_one(&h.pool)
            .await?;
    let (owner, next_owner) = if stored_owner == a.as_str() {
        (&a, &b)
    } else {
        assert_eq!(stored_owner, b.as_str());
        (&b, &a)
    };
    let mut returned = None;
    for (index, outcome) in outcomes.into_iter().enumerate() {
        match outcome {
            DispatchOutcome::Claimed(claim) => {
                assert_eq!(owner, if index == 0 { &a } else { &b });
                returned = Some(claim);
            }
            DispatchOutcome::CoordinatorUnavailable | DispatchOutcome::PartitionUnavailable => {}
            other => panic!("unexpected coordinator race outcome: {other:?}"),
        }
    }
    let stored_claims: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE state='leased'")
            .fetch_one(&h.pool)
            .await?;
    assert_eq!(stored_claims, initial_claims as i64);
    // An acquisition can briefly hold the partition while its peer prepares.
    // SKIP LOCKED deferral is valid; retry only with the recorded current owner.
    let claim = match returned {
        Some(claim) => claim,
        None => h.next(&h.dispatch(&partition, owner, 1, 1)).await?,
    };
    let dispatch = h.dispatch(&partition, owner, 1, 1);
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::CapacityUnavailable
    );
    let lease = h
        .coordinator
        .acquire(&partition, owner, Duration::from_secs(30))
        .await?
        .unwrap();
    let attempt = h.started(&claim).await?;
    sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()-interval '1 second' WHERE provider=$1").bind(partition.provider.as_str()).execute(&h.pool).await?;
    let takeover = h
        .coordinator
        .acquire(&partition, next_owner, Duration::from_secs(30))
        .await?
        .unwrap();
    assert!(takeover.fence > lease.fence);
    assert_eq!(
        h.ring
            .prepare(&partition, owner, lease.fence, NonZeroU16::new(1).unwrap())
            .await?,
        RingPreparationOutcome::StaleCoordinator
    );
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::CoordinatorUnavailable
    );
    h.complete(&attempt).await?;
    h.counters(&partition).await?;
    assert_eq!(
        h.dispatch(&partition, next_owner, 1, 1)
            .dispatch_once(&h.worker, &h.token())
            .await?,
        DispatchOutcome::RateUnavailable
    );
    let spacing:bool=sqlx::query_scalar("SELECT provider_next_slot_at>=provider_last_start_at+interval '1 hour' FROM scheduler_partitions WHERE provider=$1").bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
    assert!(spacing);
    println!(
        "durable_dispatch scenario=takeover initial_claims={initial_claims} eventual_claims=1 old_fence_rejected=true live_completion=true provider_rate_blocked=true"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or dedicated WDRR_TEST_DATABASE_URL"]
async fn shared_tenant_user_rate_authorizes_only_one_cross_provider_start() -> Result<()> {
    let h = Harness::new().await?;
    let one = key("provider-one");
    let two = key("provider-two");
    let owner = CoordinatorId::new("owner")?;
    for key in [&one, &two] {
        h.provision(key, 1, "tenant", 1, 3_600_000_000).await?;
        h.admit_queue(key, 0, 1, &[1]).await?;
    }
    let a = h.next(&h.dispatch(&one, &owner, 1, 1)).await?;
    let b = h.next(&h.dispatch(&two, &owner, 1, 1)).await?;
    let (a_started, b_started) = tokio::join!(h.start.start(&a), h.start.start(&b));
    let (attempt, declined) = match (a_started?, b_started?) {
        (
            AttemptStartOutcome::Started(attempt),
            AttemptStartOutcome::Blocked(AttemptStartBlock::UserRate),
        ) => (attempt, b),
        (
            AttemptStartOutcome::Blocked(AttemptStartBlock::UserRate),
            AttemptStartOutcome::Started(attempt),
        ) => (attempt, a),
        outcomes => panic!("only one shared-rate attempt may start: {outcomes:?}"),
    };
    assert_eq!(
        h.decline.decline(&declined).await?,
        DeclineOutcome::Declined {
            truncated_credit: 0
        }
    );
    h.complete(&attempt).await?;
    for key in [&one, &two] {
        h.counters(key).await?;
    }
    let shared:(i64,bool)=sqlx::query_as("SELECT count(*),bool_and(scope='tenant' AND next_allowed_at>clock_timestamp()) FROM scheduler_user_rates").fetch_one(&h.pool).await?;
    assert_eq!(shared, (1, true));
    let loser: (String, i32, bool) = sqlx::query_as(
        "SELECT state,previous_attempts,lease_token IS NULL FROM scheduler_jobs WHERE job_id=$1",
    )
    .bind(declined.job.id.as_str())
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(loser, ("pending".into(), 0, true));
    let uncharged: bool = sqlx::query_scalar(
        "SELECT provider_next_slot_at IS NULL FROM scheduler_partitions WHERE provider=$1",
    )
    .bind(declined.job.partition.provider.as_str())
    .fetch_one(&h.pool)
    .await?;
    assert!(uncharged);
    println!(
        "durable_dispatch scenario=shared_user_rate authorized_starts=1 loser_declined=true loser_provider_uncharged=true"
    );
    Ok(())
}
