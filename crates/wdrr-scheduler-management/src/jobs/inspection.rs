use crate::parameters::JobPath;
use crate::{
    ManagementOperation, dto,
    error::ApiError,
    jobs::views as job_views,
    router::{ApiState, AuthorizedPartition, positive_integer},
};
use axum::{
    Extension, Json,
    extract::{Query, State},
};
use serde::Deserialize;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};

use wdrr_scheduler_core::*;

pub(crate) fn read_routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(job).layer(Extension(ManagementOperation::InspectJob)))
        .routes(routes!(deliveries).layer(Extension(ManagementOperation::InspectJobDeliveries)))
}
fn scope(auth: AuthorizedPartition) -> Result<JobInspectionScope, ApiError> {
    Ok(JobInspectionScope {
        partition: auth.target.partition,
        effective_user: auth
            .target
            .effective_user
            .ok_or_else(ApiError::inconsistent)?,
        job_id: auth.target.job_id.ok_or_else(ApiError::inconsistent)?,
    })
}
#[utoipa::path(
    get, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}", operation_id = "inspectJob",
    tag = "Jobs", summary = "Inspect one job within the authorized partition and user",
    description = "Requires explicit operation and exact partition/user/job authorization before repository access. Missing jobs and wrong scopes return 404. No payload bodies, mutation tokens, or execution authority. Available only when the scoped job adapter is enabled through a _with_jobs constructor.",
    params(JobPath),
    responses(
        (status = 200, description = "Scoped job metadata.", body = dto::Job),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn job(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
) -> Result<Json<dto::Job>, ApiError> {
    let scope = scope(auth)?;
    let summary = state
        .jobs
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .scoped_job(&scope)
        .await?
        .ok_or_else(ApiError::missing)?;
    if summary.id != scope.job_id
        || summary.partition != scope.partition
        || summary.effective_user != scope.effective_user
    {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(job_views::job(&summary)?))
}
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct DeliveryQuery {
    #[param(minimum = 1, maximum = 100, default = 50, nullable = false)]
    limit: Option<u16>,
    /// Exclusive positive canonical decimal lifecycle version, at most 9223372036854775807.
    #[param(pattern = "^[1-9][0-9]*$", max_length = 19, nullable = false)]
    after_transition_version: Option<String>,
}
#[utoipa::path(
    get, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/deliveries", operation_id = "inspectJobDeliveries",
    tag = "Jobs", summary = "Page one scoped job’s outbox metadata",
    description = "Requires explicit operation and exact partition/user/job authorization before repository access. Missing jobs and wrong scopes return 404. No payload bodies, mutation tokens, or execution authority. Available only when the scoped job adapter is enabled through a _with_jobs constructor.",
    params(JobPath, DeliveryQuery),
    responses(
        (status = 200, description = "Bounded delivery snapshot; empty for known jobs without matching deliveries. Continuation uses the last returned version only when lookahead exists. Pages are separate statement snapshots.", body = dto::JobDeliveries),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn deliveries(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    query: Result<Query<DeliveryQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::JobDeliveries>, ApiError> {
    let scope = scope(auth)?;
    let Query(query) = query.map_err(|_| ApiError::invalid())?;
    let after = query
        .after_transition_version
        .as_deref()
        .map(positive_integer)
        .transpose()?
        .map(TransitionVersion::new)
        .transpose()
        .map_err(|_| ApiError::invalid())?;
    let page = DeliveryInspectionPage::new(after, query.limit.unwrap_or(50))
        .map_err(|_| ApiError::invalid())?;
    let snapshot = state
        .jobs
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .scoped_job_deliveries(&scope, &page)
        .await?
        .ok_or_else(ApiError::missing)?;
    let limit = usize::from(page.limit());
    if snapshot.deliveries.len() > limit {
        return Err(ApiError::inconsistent());
    }
    let mut previous = page.after;
    let mut ids = std::collections::HashSet::new();
    for delivery in &snapshot.deliveries {
        if delivery.job_id != scope.job_id
            || previous.is_some_and(|v| delivery.transition_version <= v)
            || !ids.insert(&delivery.id)
        {
            return Err(ApiError::inconsistent());
        }
        previous = Some(delivery.transition_version);
    }
    if snapshot
        .next_after_transition_version
        .is_some_and(|next| snapshot.deliveries.len() != limit || Some(next) != previous)
    {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(job_views::deliveries(&snapshot)?))
}
