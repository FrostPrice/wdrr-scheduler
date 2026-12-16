//! Durable integration against an independent finite-FIFO arithmetic oracle.
#[path = "support/overlapping_workers.rs"]
mod overlapping_workers;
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
        // At cost <= 4 and weight >= 1, four full visits fund any head.
        for _ in 0..self.queues.len() * 8 {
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
        panic!("oracle did not progress within bounded ring visits")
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

struct CaseSummary {
    trace: Vec<usize>,
    continuations: usize,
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
            let costs: Vec<Vec<u32>> = patterns
                .iter()
                .map(|pattern| (0..count).map(|i| pattern[i % pattern.len()]).collect())
                .collect();
            let summary = validate_case(&h, &partition, case, budget, weights, &costs).await?;
            if case == 0 {
                assert_eq!(&summary.trace[..6], &[0, 0, 1, 0, 0, 1]);
            }
            if case == 1 && budget == 1 {
                assert!(summary.continuations > 0);
            }
        }
    }
    Ok(())
}

async fn validate_case(
    h: &Harness,
    partition: &PartitionKey,
    case: usize,
    budget: u16,
    weights: &[u32],
    costs: &[Vec<u32>],
) -> Result<CaseSummary> {
    assert!((1..=32).contains(&weights.len()) && weights.len() == costs.len());
    assert!(weights.iter().all(|w| (1..=3).contains(w)));
    assert!(
        costs
            .iter()
            .all(|q| (1..=128).contains(&q.len()) && q.iter().all(|c| (1..=4).contains(c)))
    );
    let owner = CoordinatorId::new(format!("owner-{}", partition.provider))?;
    h.provision(partition, 2, "provider", 1, 1).await?;
    for (index, costs) in costs.iter().enumerate() {
        h.admit_queue(partition, index, weights[index], costs)
            .await?;
    }
    let dispatch = h.dispatch(partition, &owner, budget, 2);
    let mut oracle = Oracle::new(weights, costs);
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
        for _ in 0..weights.len() * 8 {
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
        assert_eq!(claim.job.id.as_str(), job_id(partition, index, sequence));
        assert_eq!(claim.job.cost.get(), cost);
        assert_eq!(claim.previous_attempts, 0);
        trace.push(index);
        let started = Instant::now();
        let attempt = h.started(&claim).await?;
        starts.push(started.elapsed().as_micros());
        let started = Instant::now();
        h.complete(&attempt).await?;
        completions.push(started.elapsed().as_micros());
        let queues = h.credits(partition).await?;
        assert_eq!(queues.len(), oracle.queues.len());
        for (queue_index, (actual, expected)) in queues.iter().zip(&oracle.queues).enumerate() {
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
        h.counters(partition).await?;
    }
    let elapsed = workflow.elapsed().as_micros();
    assert_eq!(trace.len(), costs.iter().map(Vec::len).sum::<usize>());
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
    let lengths: Vec<_> = costs.iter().map(Vec::len).collect();
    if lengths.iter().all(|&n| n == lengths[0]) {
        println!(
            "durable_dispatch case={case} budget={budget} queues={} jobs_per_queue={} claims={} continuations={continuations} workflow_us={elapsed} rate_us=1 max_in_flight=2",
            weights.len(),
            lengths[0],
            trace.len()
        );
    } else {
        println!(
            "durable_dispatch case={case} budget={budget} queues={} queue_lengths={lengths:?} claims={} continuations={continuations} workflow_us={elapsed} rate_us=1 max_in_flight=2",
            weights.len(),
            trace.len()
        );
    }
    Ok(CaseSummary {
        trace,
        continuations,
    })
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
            .prepare(
                &partition,
                owner,
                lease.fence,
                NonZeroU16::new(1).unwrap(),
                ClaimTiming::new(dispatch.timing, dispatch.handoff).unwrap()
            )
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
    let rates: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_user_rates")
        .fetch_one(&h.pool)
        .await?;
    assert_eq!(rates, 0, "only attempt start creates a missing rate row");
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

struct Generator(u64);
impl Generator {
    fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
fn generated_case(seed: u64) -> (Vec<u32>, Vec<Vec<u32>>) {
    assert_ne!(seed, 0);
    let mut g = Generator(seed);
    let count = 2 + (g.draw() % 2) as usize;
    let mut weights = Vec::with_capacity(count);
    let mut costs = Vec::with_capacity(count);
    for _ in 0..count {
        weights.push(1 + (g.draw() % 3) as u32);
        let len = 4 + (g.draw() % 9) as usize;
        costs.push((0..len).map(|_| 1 + (g.draw() % 4) as u32).collect());
    }
    (weights, costs)
}
#[test]
fn generated_inputs_are_reproducible_bounded_and_cover_weights_costs_and_lengths() {
    use std::collections::BTreeSet;
    let mut weights_seen = BTreeSet::new();
    let mut costs_seen = BTreeSet::new();
    let mut sizes = BTreeSet::new();
    let mut lengths = BTreeSet::new();
    let mut g = Generator(24301);
    for _ in 0..64 {
        let seed = g.draw();
        let (weights, costs) = generated_case(seed);
        assert_eq!(generated_case(seed), (weights.clone(), costs.clone()));
        assert!((2..=3).contains(&weights.len()));
        assert_eq!(weights.len(), costs.len());
        sizes.insert(weights.len());
        for weight in weights {
            assert!((1..=3).contains(&weight));
            weights_seen.insert(weight);
        }
        for queue in costs {
            assert!((4..=12).contains(&queue.len()));
            lengths.insert(queue.len());
            for cost in queue {
                assert!((1..=4).contains(&cost));
                costs_seen.insert(cost);
            }
        }
    }
    assert_eq!(weights_seen, BTreeSet::from([1, 2, 3]));
    assert_eq!(costs_seen, BTreeSet::from([1, 2, 3, 4]));
    assert_eq!(sizes, BTreeSet::from([2, 3]));
    assert!(lengths.len() > 1);
}
#[tokio::test]
#[ignore = "requires Docker or a dedicated fresh PostgreSQL test database"]
async fn generated_durable_cases_match_the_independent_oracle() -> Result<()> {
    let cases = match std::env::var("WDRR_DISPATCH_GENERATED_CASES") {
        Ok(s) => s.parse::<usize>()?,
        Err(std::env::VarError::NotPresent) => 8,
        Err(e) => return Err(e.into()),
    };
    let seed = match std::env::var("WDRR_DISPATCH_GENERATED_SEED") {
        Ok(s) => s.parse::<std::num::NonZeroU64>()?.get(),
        Err(std::env::VarError::NotPresent) => 24301,
        Err(e) => return Err(e.into()),
    };
    if !(1..=32).contains(&cases) {
        return Err(std::io::Error::other("generated cases must be in 1..=32").into());
    }
    tokio::time::timeout(Duration::from_secs(180), async {
        let h = Harness::new().await?;
        let mut g = Generator(seed);
        let mut claims = 0;
        for case in 0..cases {
            let case_seed = g.draw();
            let (weights, costs) = generated_case(case_seed);
            let budget = 1 + (case % 4) as u16;
            println!("durable_dispatch scenario=generated seed={seed} case_seed={case_seed} case={case} budget={budget} weights={weights:?} costs={costs:?}");
            let summary = validate_case(
                &h, &key(&format!("generated-{case}")), case, budget, &weights, &costs,
            ).await?;
            claims += summary.trace.len();
        }
        println!("durable_dispatch scenario=generated_complete seed={seed} cases={cases} claims={claims} oracle_match=true");
        Ok::<(), Box<dyn std::error::Error>>(())
    }).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or a dedicated fresh PostgreSQL test database"]
async fn overlapping_workers_preserve_fifo_capacity_and_progress_with_reordered_completions()
-> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), overlapping_workers::run()).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or a dedicated fresh PostgreSQL test database"]
async fn larger_draining_rings_match_oracle_and_preserve_order_across_scan_budgets() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(180), async {
        let h = Harness::new().await?;
        for count in [8usize, 32] {
            let weights: Vec<_> = (0..count).map(|i| 1 + (i % 3) as u32).collect();
            // Most users drain immediately; every fourth user retains a longer tail.
            let costs: Vec<Vec<u32>> = (0..count)
                .map(|i| {
                    let len = if i % 4 == 0 { 8 } else { 1 };
                    (0..len).map(|j| 1 + ((i + j) % 4) as u32).collect()
                })
                .collect();
            let mut expected_trace = None;
            for budget in [1, 4] {
                let partition = key(&format!("draining-{count}-{budget}"));
                let summary = validate_case(&h, &partition, count, budget, &weights, &costs).await?;
                let compared_budget = expected_trace.is_some();
                if let Some(expected) = &expected_trace {
                    assert_eq!(&summary.trace, expected, "scan budget changed claim order");
                } else {
                    expected_trace = Some(summary.trace.clone());
                }
                let last_short = summary.trace.iter().rposition(|i| i % 4 != 0).unwrap();
                assert!(summary.trace[last_short + 1..].len() >= count);
                assert!(summary.trace[last_short + 1..].iter().all(|i| i % 4 == 0));
                println!("durable_dispatch scenario=draining_ring queues={count} budget={budget} claims={} sparse_tail_claims={} oracle_match=true compared_budget={compared_budget}", summary.trace.len(), summary.trace.len() - last_short - 1);
            }
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    }).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or a dedicated fresh PostgreSQL test database"]
async fn drained_queues_reactivate_with_fresh_credit_and_continuing_fifo() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), async {
        let h = Harness::new().await?;
        let weights = [3, 2, 1];
        let costs = vec![vec![1, 3, 2, 1], vec![2, 1, 4, 1], vec![4, 1, 2, 3]];
        let mut baseline = None;
        for budget in [1, 4] {
            let partition = key(&format!("reactivation-{budget}"));
            let owner = CoordinatorId::new(format!("reactivation-owner-{budget}"))?;
            h.provision(&partition, 2, "provider", 1, 1).await?;
            let dispatch = h.dispatch(&partition, &owner, budget, 2);
            let mut trace = vec![];
            for wave in 0..3 {
                for (i, fifo) in costs.iter().enumerate() {
                    if wave == 0 {
                        h.admit_queue(&partition, i, weights[i], fifo).await?;
                    } else {
                        h.admit_queue_from(&partition, i, fifo, wave * 4).await?;
                    }
                }
                let mut oracle = Oracle::new(&weights, &costs);
                while let Some((i, sequence, cost)) = oracle.next() {
                    let claim = h.next(&dispatch).await?;
                    assert_eq!(claim.job.id.as_str(), job_id(&partition, i, wave * 4 + sequence));
                    assert_eq!(claim.job.cost.get(), cost);
                    trace.push(i);
                    let attempt = h.started(&claim).await?;
                    h.complete(&attempt).await?;
                    let queues = h.credits(&partition).await?;
                    assert_eq!(queues.len(), oracle.queues.len());
                    for (index, (actual, expected)) in queues.iter().zip(&oracle.queues).enumerate() {
                        assert_eq!(actual.0.as_str(), user(index).as_str());
                        assert_eq!(actual.1 as u64, expected.deficit);
                        assert_eq!(actual.2, expected.funded);
                        assert_eq!(actual.3 as usize, expected.costs.len());
                        assert_eq!(actual.4, (!expected.costs.is_empty()).then_some((wave * 4 + expected.served + 1) as i64));
                    }
                    h.counters(&partition).await?;
                }
                assert_eq!(dispatch.dispatch_once(&h.worker, &h.token()).await?, DispatchOutcome::NoActiveQueue);
                let queues = h.credits(&partition).await?;
                assert_eq!(queues.len(), 3);
                assert!(queues.iter().all(|q| (q.1, q.2, q.3, q.4) == (0, false, 0, None)));
                let stored: Vec<i32> = sqlx::query_scalar("SELECT weight FROM scheduler_user_queues WHERE provider=$1 ORDER BY ring_position")
                    .bind(partition.provider.as_str()).fetch_all(&h.pool).await?;
                assert_eq!(stored, vec![3, 2, 1]);
                let counts: (i64, i64) = sqlx::query_as("SELECT count(*) FILTER (WHERE j.state='succeeded'),count(o.delivery_id) FROM scheduler_jobs j LEFT JOIN scheduler_outbox o USING(job_id) WHERE j.provider=$1")
                    .bind(partition.provider.as_str()).fetch_one(&h.pool).await?;
                assert_eq!(counts, (((wave + 1) * 12) as i64, ((wave + 1) * 12) as i64));
                println!("durable_dispatch scenario=reactivation budget={budget} wave={wave} cumulative_claims={} empty_credit_reset=true fifo_continues=true weights_preserved=true", (wave + 1) * 12);
            }
            if let Some(expected) = &baseline {
                assert_eq!(&trace, expected);
            } else {
                baseline = Some(trace);
            }
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    }).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn concurrent_admission_preserves_fifo_and_capacity_with_active_workers() -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(120),
        overlapping_workers::concurrent_admission(),
    )
    .await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn same_queue_admission_and_final_completion_preserve_head_and_progress() -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(120),
        overlapping_workers::same_queue_completion(),
    )
    .await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn insufficient_deadline_skips_pending_and_retry_heads_without_credit() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("deadline");
    h.provision(&p, 1, "provider", 1, 1).await?;
    for i in 0..3 {
        h.admit_queue(&p, i, 1, &[1]).await?;
    }
    sqlx::query(
        "UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '1 second', \
        state=CASE WHEN effective_user='user-0' THEN 'pending' ELSE 'retry_wait' END \
        WHERE effective_user IN ('user-0','user-1')",
    )
    .execute(&h.pool)
    .await?;
    let owner = CoordinatorId::new("owner")?;
    let dispatch = h.dispatch(&p, &owner, 1, 1);
    for _ in 0..2 {
        assert_eq!(
            dispatch.dispatch_once(&h.worker, &h.token()).await?,
            DispatchOutcome::Continue
        );
    }
    assert_eq!(h.next(&dispatch).await?.job.effective_user, user(2));
    for q in &h.credits(&p).await?[..2] {
        assert_eq!((q.1, q.2), (0, false));
    }
    h.counters(&p).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retained_visit_skips_cancelled_successor() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("gap");
    h.provision(&p, 1, "provider", 1, 1).await?;
    h.admit_queue(&p, 0, 2, &[1, 1, 1]).await?;
    h.admit_queue(&p, 1, 1, &[1]).await?;
    let command = CancellationCommand {
        job_id: JobId::new(job_id(&p, 0, 1))?,
        actor: ActorId::new("application")?,
        reason: ErrorCode::new("cancelled")?,
    };
    let event = CompletionEvent {
        event_type: EventType::new("job.cancelled")?,
        payload_version: NonZeroU16::MIN,
        body: vec![],
    };
    let cancellations =
        wdrr_scheduler_postgres::PostgresCancellationRepository::new(h.pool.clone());
    assert!(matches!(
        cancellations
            .cancel(&command, &event, OutboxLimits::new(16)?)
            .await?,
        CancellationOutcome::Cancelled { .. }
    ));
    let owner = CoordinatorId::new("owner")?;
    let dispatch = h.dispatch(&p, &owner, 1, 1);
    let first = h.next(&dispatch).await?;
    assert_eq!(first.job.id.as_str(), job_id(&p, 0, 0));
    assert!(h.credits(&p).await?[0].2);
    let attempt = h.started(&first).await?;
    h.complete(&attempt).await?;
    let second = h.next(&dispatch).await?;
    assert_eq!(second.job.id.as_str(), job_id(&p, 0, 2));
    assert_eq!(h.credits(&p).await?[0].1, 0);
    h.counters(&p).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shared_slot_lost_between_preparation_and_claim_only_blocks_one_user() -> Result<()> {
    let h = Harness::new().await?;
    let owner = CoordinatorId::new("owner")?;
    for (i, (scope, peer_interval)) in [
        ("tenant", 2_000_000),
        ("namespace", 2_000_000),
        ("tenant", 3_000_000),
        ("namespace", 3_000_000),
    ]
    .into_iter()
    .enumerate()
    {
        let p = key(&format!("{scope}-{i}"));
        let mut peer = key(&format!("{scope}-peer-{i}"));
        if scope == "namespace" {
            peer.tenant = TenantId::new("other-tenant")?;
        }
        h.provision(&p, 1, scope, 1, 2_000_000).await?;
        h.provision(&peer, 1, scope, 1, peer_interval).await?;
        for partition in [&p, &peer] {
            h.admit_queue(partition, i, 1, &[1; 3]).await?;
        }
        h.admit_queue(&p, i + 4, 1, &[1; 3]).await?;
        let dispatch = h.dispatch(&p, &owner, 1, 1);
        let handoff = HandoffLimits::new(
            1,
            Duration::from_millis(100),
            dispatch.handoff.safety_margin(),
            ProviderLimits::new(Duration::from_micros(1), 1)?,
            dispatch.timing,
        )?;
        let timing = ClaimTiming::new(dispatch.timing, handoff)?;
        let fence = h
            .coordinator
            .acquire(&p, &owner, dispatch.coordinator_lease)
            .await?
            .unwrap()
            .fence;
        for round in 1..=3 {
            let RingPreparationOutcome::Candidate(head) = h
                .ring
                .prepare(&p, &owner, fence, dispatch.visit_budget, timing)
                .await?
            else {
                panic!("expected candidate")
            };
            let competing = h.next(&h.dispatch(&peer, &owner, 1, 1)).await?;
            assert_eq!(head.effective_user, user(i));
            let previous_slot: Option<String> = sqlx::query_scalar(
                "SELECT provider_next_slot_at::text FROM scheduler_partitions WHERE provider=$1",
            )
            .bind(p.provider.as_str())
            .fetch_one(&h.pool)
            .await?;
            let token = h.token();
            let claim = h
                .claim
                .claim(&p, &owner, fence, &head, &h.worker, &token, timing);
            let (outcome, attempt) = if round == 1 {
                // Both claims initially see no rate row. Commit the first
                // shared start only once our claimant is waiting on the job.
                let mut blocker = h.pool.begin().await?;
                sqlx::query("SELECT 1 FROM scheduler_jobs WHERE job_id=$1 FOR UPDATE")
                    .bind(head.job_id.as_str())
                    .fetch_one(&mut *blocker)
                    .await?;
                let start = async {
                    postgres::wait_for_lock_waiter(&mut blocker).await?;
                    let attempt = h.started(&competing).await?;
                    // Hold the lock past the original handoff window.
                    tokio::time::sleep(handoff.handoff_timeout()).await;
                    blocker.commit().await?;
                    Result::Ok(attempt)
                };
                let (outcome, attempt) = tokio::join!(claim, start);
                (outcome?, attempt?)
            } else {
                let attempt = h.started(&competing).await?;
                (claim.await?, attempt)
            };
            assert_eq!(outcome, ClaimOutcome::UserRateUnavailable);
            let untouched: bool = sqlx::query_scalar(
                "SELECT state='pending' AND lease_token IS NULL AND in_flight=0 \
                 AND unstarted=0 AND provider_next_slot_at::text IS NOT DISTINCT FROM $2 \
                 FROM scheduler_jobs \
                 JOIN scheduler_partitions USING(namespace,tenant,provider) WHERE job_id=$1",
            )
            .bind(head.job_id.as_str())
            .bind(previous_slot)
            .fetch_one(&h.pool)
            .await?;
            assert!(untouched);
            assert_eq!(
                h.credits(&p).await?[0],
                (format!("user-{i}"), round, false, 3, Some(1))
            );
            h.counters(&p).await?;
            h.complete(&attempt).await?;
            // Deterministically reopen A before preparing again. Only durable
            // advancement can give B the very next budget-one opportunity.
            sqlx::query(
                "UPDATE scheduler_user_rates SET next_allowed_at=clock_timestamp() WHERE scope=$1",
            )
            .bind(scope)
            .execute(&h.pool)
            .await?;
            let DispatchOutcome::Claimed(other) =
                dispatch.dispatch_once(&h.worker, &h.token()).await?
            else {
                panic!("expected B immediately after losing A's slot")
            };
            assert_eq!(other.job.effective_user, user(i + 4));
            let started = h.started(&other).await?;
            h.complete(&started).await?;
        }
        h.counters(&p).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn new_arrivals_cannot_extend_a_turn_across_takeover() -> Result<()> {
    let h = Harness::new().await?;
    for budget in [1, 4] {
        let p = key(&format!("arrivals-{budget}"));
        h.provision(&p, 1, "provider", 1, 1).await?;
        h.admit_queue(&p, 0, 1, &[1, 1, 1]).await?;
        h.admit_queue(&p, 1, 1, &[1]).await?;
        let mut owner = CoordinatorId::new("first")?;
        for (i, expected) in [0, 1, 0, 2, 0].into_iter().enumerate() {
            if i == 1 {
                sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()-interval '1 second' WHERE provider=$1")
                    .bind(p.provider.as_str()).execute(&h.pool).await?;
                owner = CoordinatorId::new("successor")?;
            }
            if i > 0 {
                h.admit_queue(&p, i + 1, 1, &[1]).await?;
            }
            let claim = h.next(&h.dispatch(&p, &owner, budget, 1)).await?;
            assert_eq!(claim.job.effective_user, user(expected));
            let attempt = h.started(&claim).await?;
            h.complete(&attempt).await?;
        }
        h.counters(&p).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn drained_queues_rejoin_in_reactivation_order_with_original_policy() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("reactivate");
    h.provision(&p, 1, "provider", 1, 1).await?;
    let owner = CoordinatorId::new("owner")?;
    let dispatch = h.dispatch(&p, &owner, 4, 1);
    for i in 0..2 {
        h.admit_queue(&p, i, 2, &[1]).await?;
    }
    for _ in 0..2 {
        let claim = h.next(&dispatch).await?;
        let attempt = h.started(&claim).await?;
        h.complete(&attempt).await?;
    }
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::NoActiveQueue
    );
    for i in [1, 0] {
        h.admit_queue_from(&p, i, &[1], 1).await?;
    }
    let queues = h.credits(&p).await?;
    assert_eq!(queues[0], ("user-1".into(), 0, false, 1, Some(2)));
    assert_eq!(queues[1], ("user-0".into(), 0, false, 1, Some(2)));
    assert_eq!(h.next(&dispatch).await?.job.effective_user, user(1));
    assert_eq!(h.credits(&p).await?[0].1, 1);
    h.counters(&p).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn blocked_lap_stops_without_rewriting_unchanged_credit() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("blocked");
    h.provision(&p, 1, "provider", 1, 1).await?;
    h.admit_queue(&p, 0, 1, &[4]).await?;
    let owner = CoordinatorId::new("owner")?;
    let dispatch = h.dispatch(&p, &owner, 256, 1);
    sqlx::query(
        "UPDATE scheduler_jobs SET state='retry_wait',ready_at=clock_timestamp()+interval '1 hour'",
    )
    .execute(&h.pool)
    .await?;
    let before: String = sqlx::query_scalar("SELECT xmin::text FROM scheduler_user_queues")
        .fetch_one(&h.pool)
        .await?;
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::Continue
    );
    let after: (String, i64) = sqlx::query_as(
        "SELECT xmin::text,(SELECT ring_turn FROM scheduler_partitions) FROM scheduler_user_queues",
    )
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(after, (before, 1));
    sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()")
        .execute(&h.pool)
        .await?;
    assert!(matches!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::Claimed(_)
    ));
    assert_eq!(
        dispatch.dispatch_once(&h.worker, &h.token()).await?,
        DispatchOutcome::Continue
    );
    let turn: i64 = sqlx::query_scalar("SELECT ring_turn FROM scheduler_partitions")
        .fetch_one(&h.pool)
        .await?;
    assert_eq!(turn, 6);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn blocked_lap_with_a_new_tail_visits_each_queue_once() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("extended");
    h.provision(&p, 1, "provider", 1, 1).await?;
    let owner = CoordinatorId::new("owner")?;
    for i in 0..2 {
        h.admit_queue(&p, i, 1, &[1]).await?;
    }
    let block = "UPDATE scheduler_jobs SET ready_at=clock_timestamp()+interval '1 hour'";
    sqlx::query(block).execute(&h.pool).await?;
    // Stop at B with the original turn bounded by B, then extend the ring.
    assert_eq!(
        h.dispatch(&p, &owner, 1, 1)
            .dispatch_once(&h.worker, &h.token())
            .await?,
        DispatchOutcome::Continue
    );
    h.admit_queue(&p, 2, 1, &[1]).await?;
    sqlx::query(block).execute(&h.pool).await?;
    // Visit B, A, then the unseen C. Wrapping to A completes the blocked lap.
    assert_eq!(
        h.dispatch(&p, &owner, 256, 1)
            .dispatch_once(&h.worker, &h.token())
            .await?,
        DispatchOutcome::Continue
    );
    let cursor: (String, i64) = sqlx::query_as(
        "SELECT effective_user, ring_turn FROM scheduler_partitions \
         JOIN scheduler_user_queues ON ring_position=ring_cursor",
    )
    .fetch_one(&h.pool)
    .await?;
    assert_eq!(cursor, ("user-0".into(), 2));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn takeover_resumes_a_funded_mid_ring_head_without_another_quantum() -> Result<()> {
    let h = Harness::new().await?;
    let p = key("mid-ring");
    h.provision(&p, 1, "provider", 1, 1).await?;
    for (i, cost) in [2, 1, 1].into_iter().enumerate() {
        h.admit_queue(&p, i, 1, &[cost]).await?;
    }
    let owner = CoordinatorId::new("first")?;
    let dispatch = h.dispatch(&p, &owner, 2, 1);
    let fence = h
        .coordinator
        .acquire(&p, &owner, dispatch.coordinator_lease)
        .await?
        .unwrap()
        .fence;
    let first = h
        .ring
        .prepare(
            &p,
            &owner,
            fence,
            dispatch.visit_budget,
            ClaimTiming::new(dispatch.timing, dispatch.handoff).unwrap(),
        )
        .await?;
    assert!(
        matches!(&first,RingPreparationOutcome::Candidate(head) if head.effective_user==user(1))
    );
    let before = h.credits(&p).await?;
    assert_eq!(before[1], ("user-1".into(), 1, true, 1, Some(1)));
    let bounds = "SELECT ring_cursor,ring_turn_end,ring_turn FROM scheduler_partitions";
    let state: (i64, i64, i64) = sqlx::query_as(bounds).fetch_one(&h.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()-interval '1 second'").execute(&h.pool).await?;
    let successor = CoordinatorId::new("next")?;
    let fence = h
        .coordinator
        .acquire(&p, &successor, dispatch.coordinator_lease)
        .await?
        .unwrap()
        .fence;
    assert_eq!(
        h.ring
            .prepare(
                &p,
                &successor,
                fence,
                NonZeroU16::MIN,
                ClaimTiming::new(dispatch.timing, dispatch.handoff).unwrap()
            )
            .await?,
        first
    );
    assert_eq!(h.credits(&p).await?, before);
    assert_eq!(
        sqlx::query_as::<_, (i64, i64, i64)>(bounds)
            .fetch_one(&h.pool)
            .await?,
        state
    );
    Ok(())
}
