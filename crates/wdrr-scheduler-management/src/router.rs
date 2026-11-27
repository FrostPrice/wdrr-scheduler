use crate::dto::ApiErrorCode as Code;
use crate::{
    ManagementAuthorizer, ManagementOperation, ManagementTarget, authorize_bearer, dto,
    error::ApiError, views,
};
use axum::{
    Extension, Json, Router,
    extract::{FromRequestParts, Path, Query, State},
    http::{StatusCode, header::CACHE_CONTROL, request::Parts},
    middleware,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Deserialize;

use std::sync::Arc;
use wdrr_scheduler_core::*;

/// Read-only ports required by the partition HTTP interface.
pub trait ManagementInspection:
    PartitionHealthInspectionRepository
    + ActiveQueueInspectionRepository
    + QueueDispatchInspectionRepository
{
}
impl<
    T: PartitionHealthInspectionRepository
        + ActiveQueueInspectionRepository
        + QueueDispatchInspectionRepository,
> ManagementInspection for T
{
}

#[derive(Clone)]
pub(crate) struct ApiState {
    pub(crate) authorizer: Arc<dyn ManagementAuthorizer>,
    pub(crate) inspection: Arc<dyn ManagementInspection>,
    pub(crate) retry_wake: Option<Arc<dyn ScopedRetryWakeRepository>>,
    pub(crate) jobs: Option<Arc<dyn ScopedJobInspectionRepository>>,
    pub(crate) controls: Option<Arc<crate::ManagementControls>>,
}
pub(crate) const ROOT: &str = "/v1/partitions/{namespace}/{tenant}/{provider}";

/// Composable, read-only router. Application policy is required for every read.
pub fn partition_inspection_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
) -> Router {
    finish(
        read_routes(),
        ApiState {
            authorizer,
            inspection,
            controls: None,
            jobs: None,
            retry_wake: None,
        },
    )
}
/// Partition reads plus explicitly enabled scoped job/history inspection.
pub fn partition_inspection_router_with_jobs(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    jobs: Arc<dyn ScopedJobInspectionRepository>,
) -> Router {
    finish(
        read_routes().merge(crate::jobs::read_routes()),
        ApiState {
            authorizer,
            inspection,
            jobs: Some(jobs),
            retry_wake: None,
            controls: None,
        },
    )
}
pub(crate) fn read_routes() -> Router<ApiState> {
    Router::new()
        .route(
            &format!("{ROOT}/health"),
            get(health).layer(Extension(ManagementOperation::InspectHealth)),
        )
        .route(
            &format!("{ROOT}/queues"),
            get(active_queues).layer(Extension(ManagementOperation::ListActiveQueues)),
        )
        .route(
            &format!("{ROOT}/queues/{{effective_user}}/dispatch"),
            get(dispatch).layer(Extension(ManagementOperation::InspectQueueDispatch)),
        )
}
pub(crate) fn finish(router: Router<ApiState>, state: ApiState) -> Router {
    router
        .fallback(|| async { ApiError::missing() })
        .method_not_allowed_fallback(|| async {
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, Code::MethodNotAllowed)
        })
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .insert(CACHE_CONTROL, "no-store".parse().unwrap());
                response
            },
        ))
        .with_state(state)
}
#[derive(Deserialize)]
struct RouteParams {
    namespace: String,
    tenant: String,
    provider: String,
    effective_user: Option<String>,
    job_id: Option<String>,
}
pub(crate) struct AuthorizedPartition {
    pub(crate) target: ManagementTarget,
    pub(crate) actor: ActorId,
}
impl FromRequestParts<ApiState> for AuthorizedPartition {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &ApiState,
    ) -> Result<Self, Self::Rejection> {
        async {
            let Path(p) = Path::<RouteParams>::from_request_parts(parts, state)
                .await
                .map_err(|_| ApiError::invalid())?;
            let operation = *parts
                .extensions
                .get::<ManagementOperation>()
                .ok_or_else(ApiError::inconsistent)?;
            let target = ManagementTarget {
                partition: PartitionKey::new(
                    NamespaceId::new(p.namespace).map_err(|_| ApiError::invalid())?,
                    TenantId::new(p.tenant).map_err(|_| ApiError::invalid())?,
                    ProviderId::new(p.provider).map_err(|_| ApiError::invalid())?,
                ),
                effective_user: p
                    .effective_user
                    .map(EffectiveUserId::new)
                    .transpose()
                    .map_err(|_| ApiError::invalid())?,
                job_id: p
                    .job_id
                    .map(JobId::new)
                    .transpose()
                    .map_err(|_| ApiError::invalid())?,
                operation,
            };
            let actor =
                authorize_bearer(state.authorizer.as_ref(), &parts.headers, &target).await?;
            if !matches!(
                operation,
                ManagementOperation::ListActiveQueues | ManagementOperation::InspectJobDeliveries
            ) && parts.uri.query().is_some_and(|q| !q.is_empty())
            {
                return Err(ApiError::invalid());
            }
            Ok::<Self, ApiError>(Self { target, actor })
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct QueueQuery {
    limit: Option<u16>,
    after_ring_position: Option<String>,
}
pub(crate) fn positive_integer(value: &str) -> Result<u64, ApiError> {
    if value.starts_with('0') || value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::invalid());
    }
    value
        .parse::<u64>()
        .ok()
        .filter(|v| *v <= i64::MAX as u64)
        .ok_or_else(ApiError::invalid)
}
async fn health(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
) -> Result<Json<dto::PartitionHealth>, ApiError> {
    let snapshot = state
        .inspection
        .partition_health(&auth.target.partition)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(views::health(&snapshot)?))
}
async fn active_queues(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    query: Result<Query<QueueQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::ActiveQueues>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid())?;
    let page = ActiveQueuePage::new(
        query
            .after_ring_position
            .as_deref()
            .map(positive_integer)
            .transpose()?,
        query.limit.unwrap_or(50),
    )
    .map_err(|_| ApiError::invalid())?;
    let snapshot = state
        .inspection
        .active_queues(&auth.target.partition, &page)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(views::active_queues(&snapshot)?))
}
async fn dispatch(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
) -> Result<Json<dto::QueueDispatch>, ApiError> {
    let user = auth
        .target
        .effective_user
        .as_ref()
        .ok_or_else(ApiError::invalid)?;
    let snapshot = state
        .inspection
        .queue_dispatch(&auth.target.partition, user)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(views::dispatch(&snapshot)?))
}
