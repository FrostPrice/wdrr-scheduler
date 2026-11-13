use crate::{
    error::ApiError,
    views::{key, optional_time, timestamp},
};
use serde_json::{Value, json};
use wdrr_scheduler_core::*;
fn state(state: StoredJobState) -> &'static str {
    match state {
        StoredJobState::Pending => "pending",
        StoredJobState::Leased => "leased",
        StoredJobState::RetryWait => "retry_wait",
        StoredJobState::Succeeded => "succeeded",
        StoredJobState::Failed => "failed",
        StoredJobState::Expired => "expired",
        StoredJobState::Cancelled => "cancelled",
        StoredJobState::Sidelined => "sidelined",
    }
}
pub(crate) fn job(j: &JobSummary) -> Result<Value, ApiError> {
    let lease=j.lease.as_ref().map(|l|Ok::<_,ApiError>(json!({"worker":l.worker.as_str(),"expires_at":timestamp(l.expires_at)?,"handoff_expires_at":timestamp(l.handoff_expires_at)?,"max_expires_at":optional_time(l.max_expires_at)?,"attempt_started_at":optional_time(l.attempt_started_at)?}))).transpose()?;
    Ok(
        json!({"id":j.id.as_str(),"partition":key(&j.partition),"effective_user":j.effective_user.as_str(),"sequence":j.sequence.to_string(),"cost":j.cost.get(),"state":state(j.state),"admitted_at":timestamp(j.admitted_at)?,"ready_at":timestamp(j.ready_at)?,"expires_at":timestamp(j.expires_at)?,"attempt_count":j.attempt_count,"transition_version":j.transition_version.to_string(),"cancellation_requested":j.cancellation_requested,"is_queue_head":j.is_queue_head,"lease":lease}),
    )
}
fn delivery(d: &DeliverySummary) -> Result<Value, ApiError> {
    Ok(
        json!({"id":d.id.as_str(),"job_id":d.job_id.as_str(),"transition_version":d.transition_version.get().to_string(),"event_type":d.event_type.as_str(),"payload_version":d.payload_version.get(),"body_size":d.body_size.to_string(),"created_at":timestamp(d.created_at)?,"published_at":optional_time(d.published_at)?,"claim_expires_at":optional_time(d.claim_expires_at)?,"observed_at":timestamp(d.observed_at)?,"publication_state":match d.publication_state {DeliveryPublicationState::Pending=>"pending",DeliveryPublicationState::Claimed=>"claimed",DeliveryPublicationState::ClaimExpired=>"claim_expired",DeliveryPublicationState::Published=>"published",DeliveryPublicationState::GenerationExhausted=>"generation_exhausted"}}),
    )
}
pub(crate) fn deliveries(snapshot: &JobDeliverySnapshot) -> Result<Value, ApiError> {
    Ok(
        json!({"deliveries":snapshot.deliveries.iter().map(delivery).collect::<Result<Vec<_>,_>>()?,"next_after_transition_version":snapshot.next_after_transition_version.map(|v|v.get().to_string())}),
    )
}
