use crate::dto;
use crate::error::ApiError;
use chrono::{DateTime, SecondsFormat, Utc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use wdrr_scheduler_core::*;

pub(crate) fn timestamp(time: SystemTime) -> Result<String, ApiError> {
    let (seconds, nanos) = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => (
            i64::try_from(d.as_secs()).map_err(|_| ApiError::inconsistent())?,
            d.subsec_nanos(),
        ),
        Err(e) => {
            let d = e.duration();
            let seconds = i64::try_from(d.as_secs()).map_err(|_| ApiError::inconsistent())?;
            if d.subsec_nanos() == 0 {
                (-seconds, 0)
            } else {
                (
                    seconds
                        .checked_neg()
                        .and_then(|s| s.checked_sub(1))
                        .ok_or_else(ApiError::inconsistent)?,
                    1_000_000_000 - d.subsec_nanos(),
                )
            }
        }
    };
    let date =
        DateTime::<Utc>::from_timestamp(seconds, nanos).ok_or_else(ApiError::inconsistent)?;
    // RFC 3339 uses four-digit years, unlike chrono's expanded-year format.
    use chrono::Datelike;
    if !(0..=9999).contains(&date.year()) {
        return Err(ApiError::inconsistent());
    }
    Ok(date.to_rfc3339_opts(SecondsFormat::AutoSi, true))
}
pub(crate) fn optional_time(time: Option<SystemTime>) -> Result<Option<String>, ApiError> {
    time.map(timestamp).transpose()
}
pub(crate) fn interval(value: Duration) -> Result<String, ApiError> {
    let micros = value.as_micros();
    if micros == 0 || micros > i64::MAX as u128 || !value.subsec_nanos().is_multiple_of(1000) {
        return Err(ApiError::inconsistent());
    }
    Ok(micros.to_string())
}
pub(crate) fn key(key: &PartitionKey) -> dto::PartitionKey {
    dto::PartitionKey {
        namespace: key.namespace.to_string(),
        tenant: key.tenant.to_string(),
        provider: key.provider.to_string(),
    }
}
pub(crate) fn mode(mode: PartitionMode) -> dto::PartitionMode {
    match mode {
        PartitionMode::Active => dto::PartitionMode::Active,
        PartitionMode::Paused => dto::PartitionMode::Paused,
        PartitionMode::Draining => dto::PartitionMode::Draining,
    }
}
pub(crate) fn scope(scope: UserRateScope) -> dto::UserRateScope {
    match scope {
        UserRateScope::ProviderOnly => dto::UserRateScope::Provider,
        UserRateScope::TenantGlobal => dto::UserRateScope::Tenant,
        UserRateScope::NamespaceGlobal => dto::UserRateScope::Namespace,
    }
}
fn partition(p: &PartitionSummary) -> Result<dto::PartitionSummary, ApiError> {
    Ok(dto::PartitionSummary {
        namespace: p.key.namespace.to_string(),
        tenant: p.key.tenant.to_string(),
        provider: p.key.provider.to_string(),
        display_alias: p.display_alias.as_ref().map(ToString::to_string),
        mode: mode(p.mode),
        user_rate_scope: scope(p.user_rate_scope),
        pending_count: p.pending_count.to_string(),
        max_pending: p.max_pending.to_string(),
        max_user_pending: p.max_user_pending.to_string(),
        in_flight: p.in_flight,
        max_in_flight: p.max_in_flight,
        unstarted: p.unstarted,
        max_unstarted: p.max_unstarted,
        coordinator_fence: p.coordinator_fence.map(|f| f.get().to_string()),
        coordinator_expires_at: optional_time(p.coordinator_expires_at)?,
    })
}
fn positive_bigint(value: u64) -> bool {
    (1..=i64::MAX as u64).contains(&value)
}
fn valid_capacity(in_flight: u32, max_in_flight: u32, unstarted: u32, max_unstarted: u32) -> bool {
    // A policy decrease can leave more live reservations than the new ceiling.
    max_in_flight <= i32::MAX as u32
        && in_flight <= i32::MAX as u32
        && max_unstarted > 0
        && max_unstarted <= max_in_flight
        && unstarted <= max_unstarted
        && unstarted <= in_flight
}
pub(crate) fn queue(q: &UserQueueSummary) -> Result<dto::Queue, ApiError> {
    if !positive_bigint(q.ring_position)
        || q.pending_count > i64::MAX as u64
        || q.deficit > i64::MAX as u64
        || q.weight.get() > i32::MAX as u32
        || (q.pending_count == 0) != q.head.is_none()
    {
        return Err(ApiError::inconsistent());
    }
    let head = q
        .head
        .as_ref()
        .map(|h| {
            if !positive_bigint(h.sequence) || h.cost.get() > i32::MAX as u32 {
                return Err(ApiError::inconsistent());
            }
            let state = match h.state {
                StoredJobState::Pending => dto::HeadState::Pending,
                StoredJobState::Leased => dto::HeadState::Leased,
                StoredJobState::RetryWait => dto::HeadState::RetryWait,
                _ => return Err(ApiError::inconsistent()),
            };
            Ok(dto::Head {
                id: h.id.to_string(),
                sequence: h.sequence.to_string(),
                cost: h.cost.get(),
                state,
                ready_at: timestamp(h.ready_at)?,
                expires_at: timestamp(h.expires_at)?,
            })
        })
        .transpose()?;
    Ok(dto::Queue {
        partition: key(&q.partition),
        effective_user: q.effective_user.to_string(),
        display_alias: q.display_alias.as_ref().map(ToString::to_string),
        ring_position: q.ring_position.to_string(),
        weight: q.weight.get(),
        deficit: q.deficit.to_string(),
        visit_funded: q.visit_funded,
        pending_count: q.pending_count.to_string(),
        held: q.held,
        head,
    })
}
pub(crate) fn health(
    target: &PartitionKey,
    h: &PartitionHealth,
) -> Result<dto::PartitionHealth, ApiError> {
    use PartitionDispatchBlock as Block;
    let p = &h.partition;
    if p.key != *target
        || p.pending_count > p.max_pending
        || !positive_bigint(p.max_pending)
        || !positive_bigint(p.max_user_pending)
        || !valid_capacity(p.in_flight, p.max_in_flight, p.unstarted, p.max_unstarted)
        || !positive_bigint(h.provider_rate_version)
        || !positive_bigint(h.provider_concurrency_version)
        || !positive_bigint(h.unstarted_capacity_version)
    {
        return Err(ApiError::inconsistent());
    }
    let coordinator_status = match (&h.coordinator_owner, p.coordinator_expires_at) {
        (None, None) => CoordinatorStatus::Unowned,
        (Some(_), Some(expiry)) if p.coordinator_fence.is_some() => {
            if expiry > h.observed_at {
                CoordinatorStatus::Live
            } else {
                CoordinatorStatus::Expired
            }
        }
        _ => return Err(ApiError::inconsistent()),
    };
    // Validate the blockers against this observation only. No queue or
    // lease recount is required, and the adapter may use any order.
    let gates = [
        (Block::Paused, p.mode == PartitionMode::Paused),
        (Block::NoPendingWork, p.pending_count == 0),
        (Block::ProviderConcurrency, p.in_flight >= p.max_in_flight),
        (Block::UnstartedCapacity, p.unstarted >= p.max_unstarted),
        (
            Block::ProviderRate,
            h.provider_next_slot_at
                .is_some_and(|slot| slot > h.observed_at),
        ),
    ];
    if h.coordinator_status != coordinator_status
        || gates.iter().filter(|(_, blocked)| *blocked).count() != h.dispatch_blockers.len()
        || gates
            .iter()
            .any(|(gate, blocked)| *blocked != h.dispatch_blockers.contains(gate))
    {
        return Err(ApiError::inconsistent());
    }
    let dispatch_blockers = h
        .dispatch_blockers
        .iter()
        .map(|b| match b {
            PartitionDispatchBlock::Paused => dto::PartitionDispatchBlock::Paused,
            PartitionDispatchBlock::NoPendingWork => dto::PartitionDispatchBlock::NoPendingWork,
            PartitionDispatchBlock::ProviderConcurrency => {
                dto::PartitionDispatchBlock::ProviderConcurrency
            }
            PartitionDispatchBlock::UnstartedCapacity => {
                dto::PartitionDispatchBlock::UnstartedCapacity
            }
            PartitionDispatchBlock::ProviderRate => dto::PartitionDispatchBlock::ProviderRate,
        })
        .collect();
    Ok(dto::PartitionHealth {
        partition: partition(&h.partition)?,
        observed_at: timestamp(h.observed_at)?,
        coordinator_owner: h.coordinator_owner.as_ref().map(ToString::to_string),
        coordinator_status: match h.coordinator_status {
            CoordinatorStatus::Unowned => dto::CoordinatorStatus::Unowned,
            CoordinatorStatus::Live => dto::CoordinatorStatus::Live,
            CoordinatorStatus::Expired => dto::CoordinatorStatus::Expired,
        },
        provider_start_interval_us: interval(h.provider_start_interval)?,
        provider_next_slot_at: optional_time(h.provider_next_slot_at)?,
        provider_rate_version: h.provider_rate_version.to_string(),
        provider_concurrency_version: h.provider_concurrency_version.to_string(),
        unstarted_capacity_version: h.unstarted_capacity_version.to_string(),
        dispatch_blockers,
    })
}
pub(crate) fn active_queues(s: &ActiveQueueSnapshot) -> Result<dto::ActiveQueues, ApiError> {
    Ok(dto::ActiveQueues {
        observed_at: timestamp(s.observed_at)?,
        queues: s.queues.iter().map(queue).collect::<Result<Vec<_>, _>>()?,
        next_after_ring_position: s.next_after_ring_position.map(|p| p.to_string()),
    })
}
pub(crate) fn dispatch(s: &QueueDispatchSnapshot) -> Result<dto::QueueDispatch, ApiError> {
    if !valid_capacity(s.in_flight, s.max_in_flight, s.unstarted, s.max_unstarted)
        || !positive_bigint(s.quantum)
        || !positive_bigint(s.max_deficit)
    {
        return Err(ApiError::inconsistent());
    }
    let blockers = s.blockers.iter().map(dispatch_block).collect();
    Ok(dto::QueueDispatch {
        queue: queue(&s.queue)?,
        observed_at: timestamp(s.observed_at)?,
        partition_mode: mode(s.partition_mode),
        user_rate_scope: scope(s.user_rate_scope),
        provider_start_interval_us: interval(s.provider_start_interval)?,
        user_start_interval_us: interval(s.user_start_interval)?,
        stored_user_start_interval_us: s.stored_user_start_interval.map(interval).transpose()?,
        provider_next_slot_at: optional_time(s.provider_next_slot_at)?,
        user_next_allowed_at: optional_time(s.user_next_allowed_at)?,
        in_flight: s.in_flight,
        max_in_flight: s.max_in_flight,
        unstarted: s.unstarted,
        max_unstarted: s.max_unstarted,
        quantum: s.quantum.to_string(),
        max_deficit: s.max_deficit.to_string(),
        blockers,
    })
}

pub(crate) fn dispatch_block(b: &QueueDispatchBlock) -> dto::QueueDispatchBlock {
    match b {
        QueueDispatchBlock::PartitionInactive => dto::QueueDispatchBlock::PartitionInactive,
        QueueDispatchBlock::QueueHeld => dto::QueueDispatchBlock::QueueHeld,
        QueueDispatchBlock::Empty => dto::QueueDispatchBlock::Empty,
        QueueDispatchBlock::HeadLeased => dto::QueueDispatchBlock::HeadLeased,
        QueueDispatchBlock::NotYetAvailable => dto::QueueDispatchBlock::NotYetAvailable,
        QueueDispatchBlock::BusinessDeadline => dto::QueueDispatchBlock::BusinessDeadline,
        QueueDispatchBlock::CancellationRequested => dto::QueueDispatchBlock::CancellationRequested,
        QueueDispatchBlock::ProviderConcurrency => dto::QueueDispatchBlock::ProviderConcurrency,
        QueueDispatchBlock::UnstartedCapacity => dto::QueueDispatchBlock::UnstartedCapacity,
        QueueDispatchBlock::ProviderRate => dto::QueueDispatchBlock::ProviderRate,
        QueueDispatchBlock::UserRate => dto::QueueDispatchBlock::UserRate,
        QueueDispatchBlock::UserRatePolicyMismatch => {
            dto::QueueDispatchBlock::UserRatePolicyMismatch
        }
    }
}
