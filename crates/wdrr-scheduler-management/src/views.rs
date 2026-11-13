use crate::error::ApiError;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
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
pub(crate) fn key(key: &PartitionKey) -> Value {
    json!({"namespace":key.namespace.as_str(),"tenant":key.tenant.as_str(),"provider":key.provider.as_str()})
}
pub(crate) fn mode(mode: PartitionMode) -> &'static str {
    match mode {
        PartitionMode::Active => "active",
        PartitionMode::Paused => "paused",
        PartitionMode::Draining => "draining",
    }
}
pub(crate) fn scope(scope: UserRateScope) -> &'static str {
    match scope {
        UserRateScope::ProviderOnly => "provider",
        UserRateScope::TenantGlobal => "tenant",
        UserRateScope::NamespaceGlobal => "namespace",
    }
}
fn partition(p: &PartitionSummary) -> Result<Value, ApiError> {
    let mut v = key(&p.key);
    let fields = json!({"mode":mode(p.mode),"user_rate_scope":scope(p.user_rate_scope),"pending_count":p.pending_count.to_string(),"max_pending":p.max_pending.to_string(),"max_user_pending":p.max_user_pending.to_string(),"in_flight":p.in_flight,"max_in_flight":p.max_in_flight,"unstarted":p.unstarted,"max_unstarted":p.max_unstarted,"coordinator_fence":p.coordinator_fence.map(|f|f.get().to_string()),"coordinator_expires_at":optional_time(p.coordinator_expires_at)?});
    v.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    Ok(v)
}
pub(crate) fn queue(q: &UserQueueSummary) -> Result<Value, ApiError> {
    let head = q.head.as_ref().map(|h| {
        let state = match h.state { StoredJobState::Pending=>"pending",StoredJobState::Leased=>"leased",StoredJobState::RetryWait=>"retry_wait",_=>return Err(ApiError::inconsistent()) };
        Ok(json!({"id":h.id.as_str(),"sequence":h.sequence.to_string(),"cost":h.cost.get(),"state":state,"ready_at":timestamp(h.ready_at)?,"expires_at":timestamp(h.expires_at)?}))
    }).transpose()?;
    Ok(
        json!({"partition":key(&q.partition),"effective_user":q.effective_user.as_str(),"ring_position":q.ring_position.to_string(),"weight":q.weight.get(),"deficit":q.deficit.to_string(),"visit_funded":q.visit_funded,"pending_count":q.pending_count.to_string(),"held":q.held,"head":head}),
    )
}
pub(crate) fn health(h: &PartitionHealth) -> Result<Value, ApiError> {
    let blockers: Vec<_> = h
        .dispatch_blockers
        .iter()
        .map(|b| match b {
            PartitionDispatchBlock::Paused => "paused",
            PartitionDispatchBlock::NoPendingWork => "no_pending_work",
            PartitionDispatchBlock::ProviderConcurrency => "provider_concurrency",
            PartitionDispatchBlock::UnstartedCapacity => "unstarted_capacity",
            PartitionDispatchBlock::ProviderRate => "provider_rate",
        })
        .collect();
    Ok(
        json!({"partition":partition(&h.partition)?,"observed_at":timestamp(h.observed_at)?,"coordinator_owner":h.coordinator_owner.as_ref().map(|o|o.as_str()),"coordinator_status":match h.coordinator_status { CoordinatorStatus::Unowned=>"unowned",CoordinatorStatus::Live=>"live",CoordinatorStatus::Expired=>"expired" },"provider_start_interval_us":interval(h.provider_start_interval)?,"provider_next_slot_at":optional_time(h.provider_next_slot_at)?,"provider_rate_version":h.provider_rate_version.to_string(),"provider_concurrency_version":h.provider_concurrency_version.to_string(),"unstarted_capacity_version":h.unstarted_capacity_version.to_string(),"dispatch_blockers":blockers}),
    )
}
pub(crate) fn active_queues(s: &ActiveQueueSnapshot) -> Result<Value, ApiError> {
    Ok(
        json!({"observed_at":timestamp(s.observed_at)?,"queues":s.queues.iter().map(queue).collect::<Result<Vec<_>,_>>()?,"next_after_ring_position":s.next_after_ring_position.map(|p|p.to_string())}),
    )
}
pub(crate) fn dispatch(s: &QueueDispatchSnapshot) -> Result<Value, ApiError> {
    let blockers: Vec<_> = s
        .blockers
        .iter()
        .map(|b| match b {
            QueueDispatchBlock::PartitionInactive => "partition_inactive",
            QueueDispatchBlock::QueueHeld => "queue_held",
            QueueDispatchBlock::Empty => "empty",
            QueueDispatchBlock::HeadLeased => "head_leased",
            QueueDispatchBlock::NotYetAvailable => "not_yet_available",
            QueueDispatchBlock::BusinessDeadline => "business_deadline",
            QueueDispatchBlock::CancellationRequested => "cancellation_requested",
            QueueDispatchBlock::ProviderConcurrency => "provider_concurrency",
            QueueDispatchBlock::UnstartedCapacity => "unstarted_capacity",
            QueueDispatchBlock::ProviderRate => "provider_rate",
            QueueDispatchBlock::UserRate => "user_rate",
            QueueDispatchBlock::UserRatePolicyMismatch => "user_rate_policy_mismatch",
        })
        .collect();
    Ok(
        json!({"queue":queue(&s.queue)?,"observed_at":timestamp(s.observed_at)?,"partition_mode":mode(s.partition_mode),"user_rate_scope":scope(s.user_rate_scope),"provider_start_interval_us":interval(s.provider_start_interval)?,"user_start_interval_us":interval(s.user_start_interval)?,"stored_user_start_interval_us":s.stored_user_start_interval.map(interval).transpose()?,"provider_next_slot_at":optional_time(s.provider_next_slot_at)?,"user_next_allowed_at":optional_time(s.user_next_allowed_at)?,"in_flight":s.in_flight,"max_in_flight":s.max_in_flight,"unstarted":s.unstarted,"max_unstarted":s.max_unstarted,"quantum":s.quantum.to_string(),"max_deficit":s.max_deficit.to_string(),"blockers":blockers}),
    )
}
