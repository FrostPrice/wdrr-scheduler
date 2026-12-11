//! Bounded scoped checks and separately authorized audited repair.
use crate::{
    ManagementAuthorizer, ManagementOperation as Op,
    controls::body,
    dto::{self, ApiErrorCode as Code},
    error::ApiError,
    openapi::MAX_BODY_BYTES,
    parameters::{PartitionPath, QueuePath},
    router::{AuthorizationState, AuthorizedPartition, finish},
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Query, Request, State},
};
use serde::Deserialize;
use std::sync::Arc;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;

/// Read-only queue and partition verification ports.
pub trait ManagementReconciliation:
    ReconciliationRepository + PartitionReconciliationRepository
{
}
impl<T: ReconciliationRepository + PartitionReconciliationRepository> ManagementReconciliation
    for T
{
}
/// Mutation ports supplied only to the explicit repair constructor.
pub struct ReconciliationRepairs {
    pub queue: Arc<dyn QueueRepairRepository>,
    pub partition: Arc<dyn PartitionCounterRepairRepository>,
}
#[derive(Clone)]
pub(crate) struct ReconciliationState {
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementReconciliation>,
    repairs: Option<Arc<ReconciliationRepairs>>,
}
impl AuthorizationState for ReconciliationState {
    fn authorizer(&self) -> &dyn ManagementAuthorizer {
        self.authorizer.as_ref()
    }
}
/// Only bounded checks. No repair repositories or mutation routes are installed.
pub fn partition_reconciliation_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementReconciliation>,
) -> Router {
    finish(
        routes(false),
        ReconciliationState {
            authorizer,
            inspection,
            repairs: None,
        },
    )
}
/// Checks and explicitly enabled queue/partition repairs, each with its own permission.
pub fn partition_reconciliation_router_with_repairs(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementReconciliation>,
    repairs: ReconciliationRepairs,
) -> Router {
    finish(
        routes(true).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        ReconciliationState {
            authorizer,
            inspection,
            repairs: Some(Arc::new(repairs)),
        },
    )
}
pub(crate) fn routes(repairs: bool) -> OpenApiRouter<ReconciliationState> {
    let router = OpenApiRouter::new()
        .routes(routes!(check_partition).layer(Extension(Op::CheckPartitionConsistency)))
        .routes(routes!(check_queue).layer(Extension(Op::CheckQueueConsistency)));
    if repairs {
        router
            .routes(routes!(repair_partition).layer(Extension(Op::RepairPartitionCounters)))
            .routes(routes!(repair_queue).layer(Extension(Op::RepairQueue)))
    } else {
        router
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
fn queue_values(v: QueueRepairValues) -> dto::QueueRepairValues {
    dto::QueueRepairValues {
        pending: v.pending.to_string(),
        head: v.head.map(|n| n.to_string()),
    }
}
fn partition_values(v: PartitionCounterValues) -> dto::PartitionCounterValues {
    dto::PartitionCounterValues {
        pending: v.pending.to_string(),
        in_flight: v.in_flight.to_string(),
        unstarted: v.unstarted.to_string(),
    }
}
#[utoipa::path(
    get,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/reconciliation",
    operation_id = "checkPartitionConsistency",
    tag = "Reconciliation",
    summary = "Check stored partition counters against active jobs",
    description = "Read-only bounded observation. Incomplete observed counts include one lookahead and are not exact totals. Exact counter matches are null when incomplete. Does not authorize repair or execution.",
    params(PartitionPath, CheckQuery),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::PartitionReconciliation),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact operation/scope denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing resource in authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn check_partition(
    auth: AuthorizedPartition,
    State(state): State<ReconciliationState>,
    query: Result<Query<CheckQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::PartitionReconciliation>, ApiError> {
    let limit = check_limit(query)?;
    let r = state
        .inspection
        .check_partition(&auth.target.partition, limit)
        .await
        .map_err(check_error)?
        .ok_or_else(ApiError::missing)?;
    if r.observed_pending > limit.get() + 1
        || r.complete != (r.observed_pending <= limit.get())
        || r.observed_in_flight > r.observed_pending
        || r.observed_unstarted > r.observed_in_flight
    {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(dto::PartitionReconciliation {
        limit: limit.get(),
        stored_pending: r.stored_pending.to_string(),
        stored_in_flight: r.stored_in_flight.to_string(),
        stored_unstarted: r.stored_unstarted.to_string(),
        observed_pending: r.observed_pending,
        observed_in_flight: r.observed_in_flight,
        observed_unstarted: r.observed_unstarted,
        complete: r.complete,
        pending_matches: r.pending_matches(),
        in_flight_matches: r.in_flight_matches(),
        unstarted_matches: r.unstarted_matches(),
        is_consistent: r.is_consistent(),
    }))
}
#[utoipa::path(
    get,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/reconciliation",
    operation_id = "checkQueueConsistency",
    tag = "Reconciliation",
    summary = "Check one queue head and pending count",
    description = "Read-only bounded observation. Incomplete observed counts include one lookahead and are not exact totals. Exact counter matches are null when incomplete. Does not authorize repair or execution.",
    params(QueuePath, CheckQuery),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::QueueReconciliation),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact operation/scope denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing resource in authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
    )
)]
async fn check_queue(
    auth: AuthorizedPartition,
    State(state): State<ReconciliationState>,
    query: Result<Query<CheckQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::QueueReconciliation>, ApiError> {
    let limit = check_limit(query)?;
    let user = auth
        .target
        .effective_user
        .ok_or_else(ApiError::inconsistent)?;
    let r = state
        .inspection
        .check_queue(&auth.target.partition, &user, limit)
        .await
        .map_err(check_error)?
        .ok_or_else(ApiError::missing)?;
    if r.observed_pending > limit.get() + 1
        || r.complete != (r.observed_pending <= limit.get())
        || (r.observed_pending == 0) != r.observed_head_sequence.is_none()
    {
        return Err(ApiError::inconsistent());
    }
    Ok(Json(dto::QueueReconciliation {
        limit: limit.get(),
        stored_pending: r.stored_pending.to_string(),
        stored_head_sequence: r.stored_head_sequence.map(|v| v.to_string()),
        observed_pending: r.observed_pending,
        observed_head_sequence: r.observed_head_sequence.map(|v| v.to_string()),
        complete: r.complete,
        head_matches: r.head_matches(),
        pending_matches: r.pending_matches(),
        is_consistent: r.is_consistent(),
    }))
}
#[utoipa::path(
    post,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/repair-counters",
    operation_id = "repairPartitionCounters",
    tag = "Reconciliation",
    summary = "Repair partition counters with authenticated audit",
    description = "Explicit repair constructor only. Authenticated actor and reason are audited atomically. Recounts current jobs under normal writer locks; never accepts correction values or uses a prior report as authority. Repeats do not audit again. Global capacity is unchanged.",
    params(PartitionPath),
    request_body(
        content = dto::RepairRequest,
        description = "Closed JSON, maximum 4096 bytes. Both limit and reason required.",
        example = json!(dto::RepairRequest {limit:100, reason:"operator-request".into()})
    ),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::PartitionRepairResult),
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
async fn repair_partition(
    auth: AuthorizedPartition,
    State(state): State<ReconciliationState>,
    request: Request,
) -> Result<Json<dto::PartitionRepairResult>, ApiError> {
    let (limit, reason) = repair_reason(body(request, &state).await?)?;
    let command = PartitionCounterRepairCommand {
        partition: auth.target.partition,
        actor: auth.actor,
        reason,
        limit,
    };
    let result = state
        .repairs
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .partition
        .repair_partition_counters(&command)
        .await
        .map_err(|e| match e {
            CounterRepairError::Unavailable => ApiError::unavailable(),
            CounterRepairError::InconsistentState => ApiError::inconsistent(),
        })?;
    Ok(Json(match result {
        CounterRepairOutcome::Repaired {
            previous,
            corrected,
        } => dto::PartitionRepairResult {
            outcome: dto::RepairState::Repaired,
            previous: Some(partition_values(previous)),
            corrected: Some(partition_values(corrected)),
        },
        CounterRepairOutcome::AlreadyCorrect => dto::PartitionRepairResult {
            outcome: dto::RepairState::AlreadyCorrect,
            previous: None,
            corrected: None,
        },
        CounterRepairOutcome::Incomplete => return Err(ApiError::conflict(Code::Incomplete)),
        CounterRepairOutcome::ExceedsLimits => return Err(ApiError::conflict(Code::ExceedsLimits)),
        CounterRepairOutcome::NotFound => return Err(ApiError::missing()),
    }))
}
#[utoipa::path(
    post,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/repair",
    operation_id = "repairQueue",
    tag = "Reconciliation",
    summary = "Repair queue head and pending count with authenticated audit",
    description = "Explicit repair constructor only. Authenticated actor and reason are audited atomically. Recounts current jobs under normal writer locks; never accepts correction values or uses a prior report as authority. Repeats do not audit again. Global capacity is unchanged.",
    params(QueuePath),
    request_body(
        content = dto::RepairRequest,
        description = "Closed JSON, maximum 4096 bytes. Both limit and reason required.",
        example = json!(dto::RepairRequest {limit:100, reason:"operator-request".into()})
    ),
    responses(
        (status = 200, description = "Bounded report or audited repair/no-op.", body = dto::QueueRepairResult),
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
async fn repair_queue(
    auth: AuthorizedPartition,
    State(state): State<ReconciliationState>,
    request: Request,
) -> Result<Json<dto::QueueRepairResult>, ApiError> {
    let (limit, reason) = repair_reason(body(request, &state).await?)?;
    let command = QueueRepairCommand {
        partition: auth.target.partition,
        effective_user: auth
            .target
            .effective_user
            .ok_or_else(ApiError::inconsistent)?,
        actor: auth.actor,
        reason,
        limit,
    };
    let result = state
        .repairs
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .queue
        .repair_queue(&command)
        .await
        .map_err(|e| match e {
            QueueRepairError::Unavailable => ApiError::unavailable(),
            QueueRepairError::InconsistentState => ApiError::inconsistent(),
        })?;
    Ok(Json(match result {
        QueueRepairOutcome::Repaired {
            previous,
            corrected,
        } => dto::QueueRepairResult {
            outcome: dto::RepairState::Repaired,
            previous: Some(queue_values(previous)),
            corrected: Some(queue_values(corrected)),
        },
        QueueRepairOutcome::AlreadyCorrect => dto::QueueRepairResult {
            outcome: dto::RepairState::AlreadyCorrect,
            previous: None,
            corrected: None,
        },
        QueueRepairOutcome::Incomplete => return Err(ApiError::conflict(Code::Incomplete)),
        QueueRepairOutcome::ExceedsLimits => return Err(ApiError::conflict(Code::ExceedsLimits)),
        QueueRepairOutcome::NotFound => return Err(ApiError::missing()),
    }))
}
