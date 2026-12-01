use crate::{
    dto,
    error::ApiError,
    views::{key, optional_time, timestamp},
};
use wdrr_scheduler_core::*;
fn state(state: StoredJobState) -> dto::JobState {
    match state {
        StoredJobState::Pending => dto::JobState::Pending,
        StoredJobState::Leased => dto::JobState::Leased,
        StoredJobState::RetryWait => dto::JobState::RetryWait,
        StoredJobState::Succeeded => dto::JobState::Succeeded,
        StoredJobState::Failed => dto::JobState::Failed,
        StoredJobState::Expired => dto::JobState::Expired,
        StoredJobState::Cancelled => dto::JobState::Cancelled,
        StoredJobState::Sidelined => dto::JobState::Sidelined,
    }
}
pub(crate) fn job(j: &JobSummary) -> Result<dto::Job, ApiError> {
    let lease = j
        .lease
        .as_ref()
        .map(|l| {
            Ok::<_, ApiError>(dto::JobLease {
                worker: l.worker.to_string(),
                expires_at: timestamp(l.expires_at)?,
                handoff_expires_at: timestamp(l.handoff_expires_at)?,
                max_expires_at: optional_time(l.max_expires_at)?,
                attempt_started_at: optional_time(l.attempt_started_at)?,
            })
        })
        .transpose()?;
    Ok(dto::Job {
        id: j.id.to_string(),
        partition: key(&j.partition),
        effective_user: j.effective_user.to_string(),
        sequence: j.sequence.to_string(),
        cost: j.cost.get(),
        state: state(j.state),
        admitted_at: timestamp(j.admitted_at)?,
        ready_at: timestamp(j.ready_at)?,
        expires_at: timestamp(j.expires_at)?,
        attempt_count: j.attempt_count,
        transition_version: j.transition_version.to_string(),
        cancellation_requested: j.cancellation_requested,
        is_queue_head: j.is_queue_head,
        lease,
    })
}
pub(crate) fn delivery(d: &DeliverySummary) -> Result<dto::Delivery, ApiError> {
    Ok(dto::Delivery {
        id: d.id.to_string(),
        job_id: d.job_id.to_string(),
        transition_version: d.transition_version.get().to_string(),
        event_type: d.event_type.to_string(),
        payload_version: d.payload_version.get(),
        body_size: d.body_size.to_string(),
        created_at: timestamp(d.created_at)?,
        published_at: optional_time(d.published_at)?,
        claim_expires_at: optional_time(d.claim_expires_at)?,
        observed_at: timestamp(d.observed_at)?,
        publication_state: match d.publication_state {
            DeliveryPublicationState::Pending => dto::PublicationState::Pending,
            DeliveryPublicationState::Claimed => dto::PublicationState::Claimed,
            DeliveryPublicationState::ClaimExpired => dto::PublicationState::ClaimExpired,
            DeliveryPublicationState::Published => dto::PublicationState::Published,
            DeliveryPublicationState::GenerationExhausted => {
                dto::PublicationState::GenerationExhausted
            }
        },
    })
}
pub(crate) fn deliveries(s: &JobDeliverySnapshot) -> Result<dto::JobDeliveries, ApiError> {
    Ok(dto::JobDeliveries {
        deliveries: s
            .deliveries
            .iter()
            .map(delivery)
            .collect::<Result<Vec<_>, _>>()?,
        next_after_transition_version: s.next_after_transition_version.map(|v| v.get().to_string()),
    })
}
