//! Opt-in scoped terminal commands with application-owned outbox events.
use crate::{
    ManagementOperation,
    controls::body,
    dto::{self, ApiErrorCode as Code, CancellationState as StateCode},
    error::ApiError,
    parameters::JobPath,
    router::{ApiState, AuthorizedPartition},
};
use axum::{
    Extension, Json,
    extract::{Request, State},
};
use std::sync::Arc;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;

/// Events are application encoded, never accepted from HTTP callers.
/// Repositories validate event size inside the terminal transaction.
pub struct JobLifecycleControls {
    pub cancellation: Arc<dyn ScopedCancellationRepository>,
    pub expiry: Arc<dyn ScopedJobExpiryRepository>,
    pub cancellation_event: CancellationEvent,
    pub expiry_event: ExpiryEvent,
    pub outbox_limits: OutboxLimits,
}
pub(crate) fn routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(cancel).layer(Extension(ManagementOperation::CancelJob)))
        .routes(routes!(expire).layer(Extension(ManagementOperation::ExpireJob)))
}
fn scope(auth: AuthorizedPartition) -> Result<(JobInspectionScope, ActorId), ApiError> {
    Ok((
        JobInspectionScope {
            partition: auth.target.partition,
            effective_user: auth
                .target
                .effective_user
                .ok_or_else(ApiError::inconsistent)?,
            job_id: auth.target.job_id.ok_or_else(ApiError::inconsistent)?,
        },
        auth.actor,
    ))
}
fn result(
    outcome: StateCode,
    terminal: Option<(DeliveryId, TransitionVersion)>,
) -> dto::CancellationResult {
    let (delivery_id, transition_version) = match terminal {
        Some((id, version)) => (
            Some(id.as_str().to_owned()),
            Some(version.get().to_string()),
        ),
        None => (None, None),
    };
    dto::CancellationResult {
        outcome,
        delivery_id,
        transition_version,
    }
}
#[utoipa::path(
    post, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/cancel", operation_id = "cancelJob",
    tag = "Jobs", summary = "Cancel queued work or request started cancellation",
    description = "Lifecycle constructor only. Exact-target authorization precedes body parsing. Scope is revalidated under writer locks. Acts on the current job without a version precondition. Terminal events and limits are application supplied. Started cancellation retains leases and reservations; expiry refuses all leased work. Does not authorize external execution.",
    params(JobPath),
    request_body(content = dto::JobLifecycleRequest, description = "Closed JSON body, maximum 4096 bytes.", example = json!(dto::JobLifecycleRequest { reason: "operator-request".into() })),
    responses(
        (status = 200, description = "Applied or already applied. Requested cancellation has null delivery/version; terminal results contain both.", body = dto::CancellationResult),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Job absent from authorized scope.", body = dto::ErrorResponse),
        (status = 409, description = "Already terminal, or expiry is not due or leased.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent state or application event/version configuration failure.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn cancel(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::CancellationResult>, ApiError> {
    let b: dto::JobLifecycleRequest = body(request, &state).await?;
    let (scope, actor) = scope(auth)?;
    let command = ScopedCancellationCommand {
        scope,
        actor,
        reason: ErrorCode::new(b.reason).map_err(|_| ApiError::invalid())?,
    };
    let controls = state
        .lifecycle
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?;
    let outcome = controls
        .cancellation
        .cancel_scoped(
            &command,
            &controls.cancellation_event,
            controls.outbox_limits,
        )
        .await
        .map_err(|e| match e {
            CancellationError::Unavailable => ApiError::unavailable(),
            CancellationError::BodyTooLarge
            | CancellationError::VersionExhausted
            | CancellationError::InconsistentState => ApiError::inconsistent(),
        })?;
    Ok(Json(match outcome {
        CancellationOutcome::Cancelled {
            delivery_id,
            transition_version,
        } => result(
            StateCode::Cancelled,
            Some((delivery_id, transition_version)),
        ),
        CancellationOutcome::AlreadyCancelled {
            delivery_id,
            transition_version,
        } => result(
            StateCode::AlreadyCancelled,
            Some((delivery_id, transition_version)),
        ),
        CancellationOutcome::Requested => result(StateCode::Requested, None),
        CancellationOutcome::AlreadyRequested => result(StateCode::AlreadyRequested, None),
        CancellationOutcome::AlreadyTerminal => {
            return Err(ApiError::conflict(Code::AlreadyTerminal));
        }
        CancellationOutcome::NotFound => return Err(ApiError::missing()),
    }))
}
#[utoipa::path(
    post, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/expire", operation_id = "expireJob",
    tag = "Jobs", summary = "Expire overdue unleased work",
    description = "Lifecycle constructor only. Exact-target authorization precedes body parsing. Scope is revalidated under writer locks. Acts on the current job without a version precondition. Terminal events and limits are application supplied. Started cancellation retains leases and reservations; expiry refuses all leased work. Does not authorize external execution.",
    params(JobPath),
    request_body(content = dto::JobLifecycleRequest, description = "Closed JSON body, maximum 4096 bytes.", example = json!(dto::JobLifecycleRequest { reason: "operator-request".into() })),
    responses(
        (status = 200, description = "Expired or already expired, with stable delivery identity and lifecycle version.", body = dto::JobExpiryResult),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Job absent from authorized scope.", body = dto::ErrorResponse),
        (status = 409, description = "Already terminal, or expiry is not due or leased.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent state or application event/version configuration failure.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn expire(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::JobExpiryResult>, ApiError> {
    let b: dto::JobLifecycleRequest = body(request, &state).await?;
    let (scope, actor) = scope(auth)?;
    let command = ScopedJobExpiryCommand {
        scope,
        actor,
        reason: ErrorCode::new(b.reason).map_err(|_| ApiError::invalid())?,
    };
    let controls = state
        .lifecycle
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?;
    let outcome = controls
        .expiry
        .expire_job_scoped(&command, &controls.expiry_event, controls.outbox_limits)
        .await
        .map_err(|e| match e {
            ExpiryError::Unavailable => ApiError::unavailable(),
            ExpiryError::BodyTooLarge
            | ExpiryError::VersionExhausted
            | ExpiryError::InconsistentState => ApiError::inconsistent(),
        })?;
    expiry_result(&command.scope.job_id, outcome).map(Json)
}

fn expiry_result(
    expected: &JobId,
    result: JobExpiryOutcome,
) -> Result<dto::JobExpiryResult, ApiError> {
    let (outcome, job) = match result {
        JobExpiryOutcome::Expired(job) => (dto::ExpiryState::Expired, job),
        JobExpiryOutcome::AlreadyExpired(job) => (dto::ExpiryState::AlreadyExpired, job),
        JobExpiryOutcome::NotDue => return Err(ApiError::conflict(Code::NotDue)),
        JobExpiryOutcome::Leased => return Err(ApiError::conflict(Code::Leased)),
        JobExpiryOutcome::AlreadyTerminal => return Err(ApiError::conflict(Code::AlreadyTerminal)),
        JobExpiryOutcome::NotFound => return Err(ApiError::missing()),
    };
    if job.job_id != *expected {
        return Err(ApiError::inconsistent());
    }
    Ok(dto::JobExpiryResult {
        outcome,
        delivery_id: job.delivery_id.as_str().to_owned(),
        transition_version: job.transition_version.get().to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mismatched_expiry_results_never_return_another_jobs_delivery() {
        let job = ExpiredJob {
            job_id: JobId::new("other").unwrap(),
            delivery_id: DeliveryId::new("other-delivery").unwrap(),
            transition_version: TransitionVersion::new(1).unwrap(),
        };
        let expected = JobId::new("authorized").unwrap();
        for result in [
            JobExpiryOutcome::Expired(job.clone()),
            JobExpiryOutcome::AlreadyExpired(job),
        ] {
            assert!(expiry_result(&expected, result).is_err());
        }
    }
}
