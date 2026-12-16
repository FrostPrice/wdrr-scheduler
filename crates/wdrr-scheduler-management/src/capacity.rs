//! Explicitly authorized global capacity checks and audited repair.
use crate::{
    AuthorizationFuture,
    auth::bearer_credential,
    controls::body,
    dto::{self, ApiErrorCode as Code},
    error::ApiError,
    openapi::MAX_BODY_BYTES,
    router::finish,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, FromRequestParts, Query, Request, State},
    http::request::Parts,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::sync::Arc;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;

/// Each operation requires independent permission over the entire scheduler database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacityOperation {
    CheckGlobalCapacity,
    RepairGlobalCapacity,
}
/// Global credentials are independent of partition/job and outbox permissions.
pub trait CapacityAuthorizer: Send + Sync {
    fn authorize_capacity<'a>(
        &'a self,
        bearer: &'a str,
        operation: CapacityOperation,
    ) -> AuthorizationFuture<'a>;
}
#[derive(Clone)]
pub(crate) struct CapacityState {
    authorizer: Arc<dyn CapacityAuthorizer>,
    inspection: Arc<dyn GlobalCapacityReconciliationRepository>,
    repairs: Option<Arc<dyn GlobalCapacityRepairRepository>>,
}
/// Install only the read-only global check.
pub fn capacity_reconciliation_router(
    authorizer: Arc<dyn CapacityAuthorizer>,
    inspection: Arc<dyn GlobalCapacityReconciliationRepository>,
) -> Router {
    finish(
        routes(false),
        CapacityState {
            authorizer,
            inspection,
            repairs: None,
        },
    )
}
/// Explicitly install the check and independently authorized audited repair.
pub fn capacity_reconciliation_router_with_repairs(
    authorizer: Arc<dyn CapacityAuthorizer>,
    inspection: Arc<dyn GlobalCapacityReconciliationRepository>,
    repairs: Arc<dyn GlobalCapacityRepairRepository>,
) -> Router {
    finish(
        routes(true).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        CapacityState {
            authorizer,
            inspection,
            repairs: Some(repairs),
        },
    )
}
pub(crate) fn routes(repairs: bool) -> OpenApiRouter<CapacityState> {
    let router = OpenApiRouter::new()
        .routes(routes!(check_capacity).layer(Extension(CapacityOperation::CheckGlobalCapacity)));
    if repairs {
        router.routes(
            routes!(repair_capacity).layer(Extension(CapacityOperation::RepairGlobalCapacity)),
        )
    } else {
        router
    }
}
struct AuthorizedCapacity {
    actor: ActorId,
}
impl FromRequestParts<CapacityState> for AuthorizedCapacity {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &CapacityState,
    ) -> Result<Self, Self::Rejection> {
        async {
            let operation = *parts
                .extensions
                .get::<CapacityOperation>()
                .ok_or_else(ApiError::inconsistent)?;
            let bearer = bearer_credential(&parts.headers)?;
            let actor = state
                .authorizer
                .authorize_capacity(bearer, operation)
                .await?;
            if operation == CapacityOperation::RepairGlobalCapacity
                && parts.uri.query().is_some_and(|query| !query.is_empty())
            {
                return Err(ApiError::invalid());
            }
            Ok::<_, ApiError>(Self { actor })
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
struct CheckQuery {
    /// Exact-verification budget; adapters may examine one extra row.
    #[param(minimum = 1, maximum = 1000, default = 100, nullable = false)]
    limit: Option<u16>,
}
fn check_limit(
    query: Result<Query<CheckQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<ReconciliationLimit, ApiError> {
    let Query(q) = query.map_err(|_| ApiError::invalid())?;
    ReconciliationLimit::new(q.limit.unwrap_or(100)).map_err(|_| ApiError::invalid())
}
fn check_error(error: ReconciliationError) -> ApiError {
    match error {
        ReconciliationError::Unavailable => ApiError::unavailable(),
        ReconciliationError::InconsistentState => ApiError::inconsistent(),
    }
}
fn repair_reason(b: dto::RepairRequest) -> Result<(ReconciliationLimit, ErrorCode), ApiError> {
    Ok((
        ReconciliationLimit::new(b.limit).map_err(|_| ApiError::invalid())?,
        ErrorCode::new(b.reason).map_err(|_| ApiError::invalid())?,
    ))
}
#[utoipa::path(
    get,
    path = "/v1/capacity/reconciliation",
    operation_id = "checkGlobalCapacity",
    tag = "Reconciliation",
    summary = "Check global pending capacity against active jobs",
    description = "Read-only bounded observation. Incomplete observed counts include one lookahead and are not exact totals. Exact counter matches are null when incomplete. Does not authorize repair or execution.",
    params(CheckQuery),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::GlobalCapacityReconciliation),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact operation/scope denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing resource in authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn check_capacity(
    _: AuthorizedCapacity,
    State(state): State<CapacityState>,
    query: Result<Query<CheckQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::GlobalCapacityReconciliation>, ApiError> {
    let limit = check_limit(query)?;
    let r = state
        .inspection
        .check_global_capacity(limit)
        .await
        .map_err(check_error)?
        .ok_or_else(ApiError::missing)?;
    if r.observed_pending > limit.get() + 1 || r.complete != (r.observed_pending <= limit.get()) {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(dto::GlobalCapacityReconciliation {
        limit: limit.get(),
        stored_pending: r.stored_pending.to_string(),
        observed_pending: r.observed_pending,
        complete: r.complete,
        pending_matches: r.pending_matches(),
        is_consistent: r.is_consistent(),
    }))
}
#[utoipa::path(
    post,
    path = "/v1/capacity/repair",
    operation_id = "repairGlobalCapacity",
    tag = "Reconciliation",
    summary = "Repair global pending capacity with authenticated audit",
    description = "Explicit repair constructor only. Authenticated actor and reason are audited atomically. Recounts current jobs under normal writer locks; never accepts correction values or uses a prior report as authority. Repeats do not audit again. Only global pending capacity changes; admissions and terminal transitions wait on the singleton lock.",
    request_body(
        content = dto::RepairRequest,
        description = "Closed JSON, maximum 4096 bytes. Both limit and reason required.",
        example = json!(dto::RepairRequest {limit:100, reason:"operator-request".into()})
    ),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::GlobalCapacityRepairResult),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact operation/scope denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing resource in authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Incomplete verification or observed values above policy limits; no repair committed.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse),
    )
)]
async fn repair_capacity(
    auth: AuthorizedCapacity,
    State(state): State<CapacityState>,
    request: Request,
) -> Result<Json<dto::GlobalCapacityRepairResult>, ApiError> {
    let (limit, reason) = repair_reason(body(request, &state).await?)?;
    let command = GlobalCapacityRepairCommand {
        actor: auth.actor,
        reason,
        limit,
    };
    let result = state
        .repairs
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .repair_global_capacity(&command)
        .await
        .map_err(|e| match e {
            CounterRepairError::Unavailable => ApiError::unavailable(),
            CounterRepairError::InconsistentState => ApiError::inconsistent(),
        })?;
    Ok(Json(match result {
        CounterRepairOutcome::Repaired {
            previous,
            corrected,
        } => dto::GlobalCapacityRepairResult {
            outcome: dto::RepairState::Repaired,
            previous: Some(previous.to_string()),
            corrected: Some(corrected.to_string()),
        },
        CounterRepairOutcome::AlreadyCorrect => dto::GlobalCapacityRepairResult {
            outcome: dto::RepairState::AlreadyCorrect,
            previous: None,
            corrected: None,
        },
        CounterRepairOutcome::Incomplete => return Err(ApiError::conflict(Code::Incomplete)),
        CounterRepairOutcome::ExceedsLimits => return Err(ApiError::conflict(Code::ExceedsLimits)),
        CounterRepairOutcome::NotFound => return Err(ApiError::missing()),
    }))
}
