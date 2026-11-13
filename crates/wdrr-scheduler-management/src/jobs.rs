use crate::{
    ManagementOperation,
    error::ApiError,
    job_views,
    router::{ApiState, AuthorizedPartition, ROOT, positive_integer},
};
use axum::{
    Extension, Json, Router,
    extract::{Query, State},
    routing::get,
};
use serde::Deserialize;
use serde_json::Value;
use wdrr_scheduler_core::*;

pub(crate) fn read_routes() -> Router<ApiState> {
    let root = format!("{ROOT}/queues/{{effective_user}}/jobs/{{job_id}}");
    Router::new()
        .route(
            &root,
            get(job).layer(Extension(ManagementOperation::InspectJob)),
        )
        .route(
            &format!("{root}/deliveries"),
            get(deliveries).layer(Extension(ManagementOperation::InspectJobDeliveries)),
        )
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
async fn job(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
) -> Result<Json<Value>, ApiError> {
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
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryQuery {
    limit: Option<u16>,
    after_transition_version: Option<String>,
}
async fn deliveries(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    query: Result<Query<DeliveryQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<Value>, ApiError> {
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
    if snapshot.deliveries.iter().any(|d| d.job_id != scope.job_id) {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(job_views::deliveries(&snapshot)?))
}
