use std::time::{Duration, SystemTime};
use wdrr_scheduler_core::*;

/// Exact family/scope identity. Pages and sampling budgets are distinct keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionKey {
    ProviderRate(PartitionKey),
    UserRate(UserRateKey),
    ProviderConcurrency(PartitionKey),
    UnstartedCapacity(PartitionKey),
    PartitionHealth(PartitionKey),
    ActiveQueues {
        partition: PartitionKey,
        page: ActiveQueuePage,
    },
    Wake {
        partition: PartitionKey,
        limit: EligibilityLimit,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionValue {
    ProviderRate(ProviderRateSnapshot),
    UserRate(UserRateSnapshot),
    ProviderConcurrency(ProviderConcurrencySnapshot),
    UnstartedCapacity(UnstartedCapacitySnapshot),
    PartitionHealth(Box<PartitionHealth>),
    ActiveQueues(ActiveQueueSnapshot),
    Wake(PartitionWakeHint),
}
/// Locally ready identity at a prior observation, never a `PreparedHead`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateHint {
    pub effective_user: EffectiveUserId,
    pub job_id: JobId,
    pub ring_position: u64,
    pub ready_at: SystemTime,
    pub expires_at: SystemTime,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateHints {
    pub observed_at: SystemTime,
    pub examined_count: u16,
    pub next_after_ring_position: Option<u64>,
    pub heads: Vec<CandidateHint>,
}
impl ProjectionValue {
    /// Returns only a durable policy version; counts/readiness are not versioned
    /// configuration and must never be treated as execution authority.
    pub fn policy_version(&self) -> Option<u64> {
        match self {
            Self::ProviderRate(v) => Some(v.version),
            Self::UserRate(v) => Some(v.version),
            Self::ProviderConcurrency(v) => Some(v.version),
            Self::UnstartedCapacity(v) => Some(v.version),
            _ => None,
        }
    }
    /// Reject malformed/custom-source values before storage or encoding.
    pub fn validate_for(&self, key: &ProjectionKey) -> Result<(), InspectionError> {
        let valid = match (key, self) {
            (ProjectionKey::ProviderRate(_), Self::ProviderRate(v)) => {
                version(v.version) && anchor(v.last_authorized_start_at, v.next_slot_at)
            }
            (ProjectionKey::UserRate(_), Self::UserRate(v)) => {
                version(v.version) && anchor(v.last_authorized_start_at, v.next_slot_at)
            }
            (ProjectionKey::ProviderConcurrency(_), Self::ProviderConcurrency(v)) => {
                version(v.version)
                    && capacity(
                        v.max_in_flight.get(),
                        v.max_unstarted.get(),
                        v.in_flight,
                        v.unstarted,
                    )
            }
            (ProjectionKey::UnstartedCapacity(_), Self::UnstartedCapacity(v)) => {
                version(v.version)
                    && capacity(
                        v.max_in_flight.get(),
                        v.max_unstarted.get(),
                        v.in_flight,
                        v.unstarted,
                    )
            }
            (ProjectionKey::PartitionHealth(key), Self::PartitionHealth(v)) => {
                valid_health(key, v)
                    && interval(v.provider_start_interval)
                    && version(v.provider_rate_version)
                    && version(v.provider_concurrency_version)
                    && version(v.unstarted_capacity_version)
            }
            (ProjectionKey::ActiveQueues { partition, page }, Self::ActiveQueues(v)) => {
                valid_page(partition, page, v)
            }
            (ProjectionKey::Wake { limit, .. }, Self::Wake(v)) => {
                v.sampled_count <= limit.get()
                    && (v.complete || v.sampled_count == limit.get())
                    && (v.next_timed_opportunity_at.is_none()
                        || (v.complete
                            && v.sampled_count > 0
                            && v.next_timed_opportunity_at
                                .is_some_and(|t| t >= v.observed_at)))
            }
            _ => false,
        };
        if valid {
            Ok(())
        } else {
            Err(InspectionError::InconsistentState)
        }
    }
    /// Derive bounded provisional head hints from a validated page. Shared rates,
    /// credit, cursor, live ownership and execution budgets are not checked.
    pub fn candidate_hints(&self, key: &ProjectionKey) -> Result<CandidateHints, InspectionError> {
        self.validate_for(key)?;
        let Self::ActiveQueues(page) = self else {
            return Err(InspectionError::InconsistentState);
        };
        let mut heads = Vec::new();
        for queue in &page.queues {
            let Some(head) = &queue.head else {
                return Err(InspectionError::InconsistentState);
            };
            if !queue.held
                && matches!(
                    head.state,
                    StoredJobState::Pending | StoredJobState::RetryWait
                )
                && head.ready_at <= page.observed_at
                && head.expires_at > page.observed_at
            {
                heads.push(CandidateHint {
                    effective_user: queue.effective_user.clone(),
                    job_id: head.id.clone(),
                    ring_position: queue.ring_position,
                    ready_at: head.ready_at,
                    expires_at: head.expires_at,
                });
            }
        }
        Ok(CandidateHints {
            observed_at: page.observed_at,
            examined_count: page.queues.len() as u16,
            next_after_ring_position: page.next_after_ring_position,
            heads,
        })
    }
}
fn version(v: u64) -> bool {
    v > 0 && v <= i64::MAX as u64
}
fn anchor(last: Option<SystemTime>, next: Option<SystemTime>) -> bool {
    last.is_none_or(|last| next.is_some_and(|next| next >= last))
}
fn capacity(max: u32, unstarted_max: u32, used: u32, unstarted: u32) -> bool {
    max > 0
        && max <= i32::MAX as u32
        && unstarted_max > 0
        && unstarted_max <= max
        && used <= i32::MAX as u32
        && unstarted <= used
        && unstarted <= unstarted_max
}
fn valid_page(key: &PartitionKey, request: &ActiveQueuePage, page: &ActiveQueueSnapshot) -> bool {
    if page.queues.len() > usize::from(request.limit()) {
        return false;
    }
    let mut previous = request.after_ring_position().unwrap_or(0);
    for (index, queue) in page.queues.iter().enumerate() {
        if request.user_match().is_some_and(|value| {
            queue.effective_user.as_str() != value.as_str()
                && queue.display_alias.as_ref() != Some(value)
        }) || queue.partition != *key
            || queue.ring_position <= previous
            || queue.ring_position > i64::MAX as u64
            || queue.pending_count == 0
            || queue.pending_count > i64::MAX as u64
            || queue.deficit > i64::MAX as u64
            || queue.weight.get() > i32::MAX as u32
        {
            return false;
        }
        let Some(head) = &queue.head else {
            return false;
        };
        if head.sequence == 0
            || head.sequence > i64::MAX as u64
            || head.cost.get() > i32::MAX as u32
            || !matches!(
                head.state,
                StoredJobState::Pending | StoredJobState::RetryWait | StoredJobState::Leased
            )
        {
            return false;
        }
        if page.queues[..index].iter().any(|old| {
            old.effective_user == queue.effective_user
                || old
                    .head
                    .as_ref()
                    .is_some_and(|old_head| old_head.id == head.id)
        }) {
            return false;
        }
        previous = queue.ring_position;
    }
    page.next_after_ring_position.is_none_or(|cursor| {
        !page.queues.is_empty()
            && cursor == previous
            && page.queues.len() == usize::from(request.limit())
    })
}

fn interval(v: Duration) -> bool {
    v.as_micros() > 0 && v.as_micros() <= i64::MAX as u128 && v.subsec_nanos().is_multiple_of(1000)
}

fn valid_health(key: &PartitionKey, v: &PartitionHealth) -> bool {
    use PartitionDispatchBlock as Block;
    let p = &v.partition;
    if p.key != *key
        || p.pending_count > p.max_pending
        || p.max_pending == 0
        || p.max_pending > i64::MAX as u64
        || p.max_user_pending == 0
        || p.max_user_pending > i64::MAX as u64
        || !capacity(p.max_in_flight, p.max_unstarted, p.in_flight, p.unstarted)
    {
        return false;
    }
    // These gates are all part of the same snapshot. Require each
    // observed blocker exactly once without imposing a wire order.
    let gates = [
        (Block::Paused, p.mode == PartitionMode::Paused),
        (Block::NoPendingWork, p.pending_count == 0),
        (Block::ProviderConcurrency, p.in_flight >= p.max_in_flight),
        (Block::UnstartedCapacity, p.unstarted >= p.max_unstarted),
        (
            Block::ProviderRate,
            v.provider_next_slot_at
                .is_some_and(|slot| slot > v.observed_at),
        ),
    ];
    if gates.iter().filter(|(_, blocked)| *blocked).count() != v.dispatch_blockers.len()
        || gates
            .iter()
            .any(|(gate, blocked)| *blocked != v.dispatch_blockers.contains(gate))
    {
        return false;
    }
    match (
        v.coordinator_status,
        v.coordinator_owner.as_ref(),
        p.coordinator_expires_at,
    ) {
        (CoordinatorStatus::Unowned, None, None) => true,
        (CoordinatorStatus::Live, Some(_), Some(expiry)) => {
            p.coordinator_fence.is_some() && expiry > v.observed_at
        }
        (CoordinatorStatus::Expired, Some(_), Some(expiry)) => {
            p.coordinator_fence.is_some() && expiry <= v.observed_at
        }
        _ => false,
    }
}
