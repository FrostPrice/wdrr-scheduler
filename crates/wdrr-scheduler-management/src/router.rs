use crate::dto::ApiErrorCode as Code;
use crate::openapi::{
    CACHE_CONTROL as CACHE_CONTROL_VALUE, ManagementApiProfile, registered_routes,
};
use crate::parameters::JobPath;
use crate::parameters::PartitionPath;
use crate::parameters::QueuePath;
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
};
use serde::Deserialize;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};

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
    pub(crate) lifecycle: Option<Arc<crate::JobLifecycleControls>>,
    pub(crate) controls: Option<Arc<crate::ManagementControls>>,
}

/// Composable, read-only router. Application policy is required for every read.
pub fn partition_inspection_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
) -> Router {
    finish(
        registered_routes(ManagementApiProfile::PartitionInspection),
        ApiState {
            authorizer,
            inspection,
            controls: None,
            jobs: None,
            retry_wake: None,
            lifecycle: None,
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
        registered_routes(ManagementApiProfile::PartitionInspectionWithJobs),
        ApiState {
            authorizer,
            inspection,
            jobs: Some(jobs),
            retry_wake: None,
            lifecycle: None,
            controls: None,
        },
    )
}
pub(crate) fn read_routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(health).layer(Extension(ManagementOperation::InspectHealth)))
        .routes(routes!(active_queues).layer(Extension(ManagementOperation::ListActiveQueues)))
        .routes(routes!(dispatch).layer(Extension(ManagementOperation::InspectQueueDispatch)))
}
pub(crate) fn finish<S: Clone + Send + Sync + 'static>(
    router: OpenApiRouter<S>,
    state: S,
) -> Router {
    let (router, _) = router.split_for_parts();
    router
        .fallback(|| async { ApiError::missing() })
        .method_not_allowed_fallback(|| async {
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, Code::MethodNotAllowed)
        })
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .insert(CACHE_CONTROL, CACHE_CONTROL_VALUE.parse().unwrap());
                response
            },
        ))
        .with_state(state)
}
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
pub(crate) trait AuthorizationState: Send + Sync {
    fn authorizer(&self) -> &dyn ManagementAuthorizer;
}
impl AuthorizationState for ApiState {
    fn authorizer(&self) -> &dyn ManagementAuthorizer {
        self.authorizer.as_ref()
    }
}
impl<S: AuthorizationState> FromRequestParts<S> for AuthorizedPartition {
    type Rejection = Response;
    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        async {
            let operation = *parts
                .extensions
                .get::<ManagementOperation>()
                .ok_or_else(ApiError::inconsistent)?;
            crate::parameters::validate_encoding(parts.uri.path())?;
            let p: RouteParams = match operation {
                ManagementOperation::InspectJob
                | ManagementOperation::InspectJobDeliveries
                | ManagementOperation::WakeRetry
                | ManagementOperation::CancelJob
                | ManagementOperation::ExpireJob => {
                    let Path(p) = Path::<JobPath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    RouteParams {
                        namespace: p.namespace,
                        tenant: p.tenant,
                        provider: p.provider,
                        effective_user: Some(p.effective_user),
                        job_id: Some(p.job_id),
                    }
                }
                ManagementOperation::InspectQueueDispatch
                | ManagementOperation::SetQueueHold
                | ManagementOperation::SetQueueWeight
                | ManagementOperation::SetUserDisplayAlias
                | ManagementOperation::CheckQueueConsistency
                | ManagementOperation::RepairQueue => {
                    let Path(p) = Path::<QueuePath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    RouteParams {
                        namespace: p.namespace,
                        tenant: p.tenant,
                        provider: p.provider,
                        effective_user: Some(p.effective_user),
                        job_id: None,
                    }
                }
                _ => {
                    let Path(p) = Path::<PartitionPath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    RouteParams {
                        namespace: p.namespace,
                        tenant: p.tenant,
                        provider: p.provider,
                        effective_user: None,
                        job_id: None,
                    }
                }
            };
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
            let actor = authorize_bearer(state.authorizer(), &parts.headers, &target).await?;
            if let Some(query) = parts.uri.query().filter(|q| !q.is_empty()) {
                match operation {
                    ManagementOperation::ListActiveQueues
                    | ManagementOperation::InspectEligibility
                    | ManagementOperation::InspectJobDeliveries
                    | ManagementOperation::CheckPartitionConsistency
                    | ManagementOperation::CheckQueueConsistency => {
                        crate::parameters::validate_encoding(query)?;
                    }
                    _ => return Err(ApiError::invalid()),
                }
            }
            Ok::<Self, ApiError>(Self { target, actor })
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
#[derive(Deserialize, Default, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct QueueQuery {
    #[param(minimum = 1, maximum = 100, default = 50, nullable = false)]
    limit: Option<u16>,
    /// Exclusive positive canonical decimal ring position, at most 9223372036854775807.
    #[param(pattern = "^[1-9][0-9]*$", max_length = 19, nullable = false)]
    after_ring_position: Option<String>,
    /// Exact effective-user ID or display alias. Shared aliases return every matching active queue.
    #[param(min_length = 1, max_length = 255, nullable = false)]
    user_match: Option<String>,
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
#[utoipa::path(
    get, path = "/v1/partitions/{namespace}/{tenant}/{provider}/health", operation_id = "inspectPartitionHealth",
    tag = "Partitions", summary = "Inspect stored partition health",
    description = "Inspect stored partition health",
    params(PartitionPath),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::PartitionHealth),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn health(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
) -> Result<Json<dto::PartitionHealth>, ApiError> {
    let snapshot = state
        .inspection
        .partition_health(&auth.target.partition)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(views::health(&auth.target.partition, &snapshot)?))
}
#[utoipa::path(
    get, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues", operation_id = "listActiveQueues",
    tag = "Queues", summary = "Page stored active user queues",
    description = "Page stored active user queues",
    params(PartitionPath, QueueQuery),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::ActiveQueues),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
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
    let page = match query.user_match {
        Some(value) => page.with_user_match(
            wdrr_scheduler_core::DisplayAlias::new(value).map_err(|_| ApiError::invalid())?,
        ),
        None => page,
    };
    let snapshot = state
        .inspection
        .active_queues(&auth.target.partition, &page)
        .await?
        .ok_or_else(ApiError::missing)?;
    let limit = usize::from(page.limit());
    if snapshot.queues.len() > limit {
        return Err(ApiError::inconsistent());
    }
    let mut previous = page.after_ring_position().unwrap_or(0);
    let mut users = std::collections::HashSet::new();
    let mut heads = std::collections::HashSet::new();
    for queue in &snapshot.queues {
        let head = queue.head.as_ref().ok_or_else(ApiError::inconsistent)?;
        if queue.partition != auth.target.partition
            || queue.pending_count == 0
            || queue.ring_position <= previous
            || !users.insert(&queue.effective_user)
            || !heads.insert(&head.id)
            || page.user_match().is_some_and(|filter| {
                queue.effective_user.as_str() != filter.as_str()
                    && queue.display_alias.as_ref() != Some(filter)
            })
        {
            return Err(ApiError::inconsistent());
        }
        previous = queue.ring_position;
    }
    if snapshot
        .next_after_ring_position
        .is_some_and(|next| snapshot.queues.len() != limit || next != previous)
    {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(views::active_queues(&snapshot)?))
}
#[utoipa::path(
    get, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/dispatch", operation_id = "inspectQueueDispatch",
    tag = "Queues", summary = "Inspect one queue and observed dispatch blockers",
    description = "Inspect one queue and observed dispatch blockers",
    params(QueuePath),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::QueueDispatch),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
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
    if snapshot.queue.partition != auth.target.partition || snapshot.queue.effective_user != *user {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(views::dispatch(&snapshot)?))
}
