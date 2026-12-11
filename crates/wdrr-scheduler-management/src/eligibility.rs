//! Optional bounded partition eligibility observations.
use crate::{
    ManagementAuthorizer, ManagementOperation, dto,
    error::ApiError,
    parameters::PartitionPath,
    router::{AuthorizationState, AuthorizedPartition, finish},
    views,
};
use axum::{
    Extension, Json, Router,
    extract::{Query, State},
};
use serde::Deserialize;
use std::sync::Arc;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;
#[derive(Clone)]
pub(crate) struct EligibilityState {
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn PartitionEligibilityInspectionRepository>,
}
impl AuthorizationState for EligibilityState {
    fn authorizer(&self) -> &dyn ManagementAuthorizer {
        self.authorizer.as_ref()
    }
}
/// Explicitly install aggregate diagnostics; existing constructors are unchanged.
pub fn partition_eligibility_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn PartitionEligibilityInspectionRepository>,
) -> Router {
    finish(
        routes(),
        EligibilityState {
            authorizer,
            inspection,
        },
    )
}
pub(crate) fn routes() -> OpenApiRouter<EligibilityState> {
    OpenApiRouter::new()
        .routes(routes!(eligibility).layer(Extension(ManagementOperation::InspectEligibility)))
}
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
struct EligibilityQuery {
    #[param(minimum = 1, maximum = 1000, default = 100, nullable = false)]
    limit: Option<u16>,
}
#[utoipa::path(
    get,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/eligibility",
    operation_id = "inspectPartitionEligibility",
    tag = "Diagnostics",
    summary = "Observe bounded queue eligibility and readiness age",
    description = "Independent exact-partition InspectEligibility permission. Classifies an oldest ring-position prefix of stored active queues. Incomplete counts and oldest readiness describe only that prefix. Blocker counts may overlap. Age measures time since persisted readiness, not continuous eligibility or admission age. Never establishes execution authority, reconciliation, or completed drain.",
    params(PartitionPath, EligibilityQuery),
    responses(
        (status = 200, description = "Bounded read-only observation.", body = dto::PartitionEligibility),
        (status = 400, description = "Invalid query.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact operation/scope denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing partition.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse)
    )
)]
async fn eligibility(
    auth: AuthorizedPartition,
    State(state): State<EligibilityState>,
    query: Result<Query<EligibilityQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::PartitionEligibility>, ApiError> {
    let Query(q) = query.map_err(|_| ApiError::invalid())?;
    let limit = EligibilityLimit::new(q.limit.unwrap_or(100)).map_err(|_| ApiError::invalid())?;
    let r = state
        .inspection
        .partition_eligibility(&auth.target.partition, limit)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(eligibility_view(&r, limit)?))
}
pub(crate) fn eligibility_view(
    r: &PartitionEligibility,
    limit: EligibilityLimit,
) -> Result<dto::PartitionEligibility, ApiError> {
    let blocked = r
        .sampled_count
        .checked_sub(r.eligible_count)
        .ok_or_else(ApiError::inconsistent)?;
    let mut seen = Vec::new();
    if r.sampled_count > limit.get()
        || (!r.complete && r.sampled_count != limit.get())
        || (r.eligible_count == 0) != r.oldest_eligible_ready_at.is_none()
    {
        return Err(ApiError::inconsistent());
    }
    for b in &r.blockers {
        if b.count == 0 || b.count > blocked || seen.contains(&b.blocker) {
            return Err(ApiError::inconsistent());
        }
        seen.push(b.blocker);
    }
    if r.blockers.iter().map(|b| u32::from(b.count)).sum::<u32>() < u32::from(blocked) {
        return Err(ApiError::inconsistent());
    }
    let age = r
        .oldest_eligible_ready_at
        .map(|ready| {
            r.observed_at
                .duration_since(ready)
                .map(|age| age.as_micros().to_string())
                .map_err(|_| ApiError::inconsistent())
        })
        .transpose()?;
    Ok(dto::PartitionEligibility {
        observed_at: views::timestamp(r.observed_at)?,
        sample_limit: limit.get(),
        sampled_count: r.sampled_count,
        complete: r.complete,
        eligible_count: r.eligible_count,
        blockers: r
            .blockers
            .iter()
            .map(|b| dto::EligibilityBlockCount {
                blocker: views::dispatch_block(&b.blocker),
                count: b.count,
            })
            .collect(),
        oldest_eligible_ready_at: views::optional_time(r.oldest_eligible_ready_at)?,
        oldest_eligible_ready_age_us: age,
    })
}
