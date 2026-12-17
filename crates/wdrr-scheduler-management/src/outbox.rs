//! Optional global diagnostics. Partition permissions never grant global reads.
use crate::{
    AuthorizationFuture,
    auth::bearer_credential,
    dto,
    error::ApiError,
    jobs::views as job_views,
    router::finish,
    views::{optional_time, timestamp},
};
use axum::{
    Extension, Json, Router,
    extract::{FromRequestParts, Query, State},
    http::request::Parts,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::{sync::Arc, time::SystemTime};
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;

/// Each permission covers the entire scheduler database, across all partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxOperation {
    ListUnpublished,
    InspectHealth,
}
/// Explicit global credential/access boundary, separate from ManagementAuthorizer.
/// A partition or job permission never implies either of these operations.
pub trait OutboxAuthorizer: Send + Sync {
    fn authorize_outbox<'a>(
        &'a self,
        bearer: &'a str,
        operation: OutboxOperation,
    ) -> AuthorizationFuture<'a>;
}
pub trait OutboxInspection:
    OutboxBacklogInspectionRepository + OutboxHealthInspectionRepository
{
}
impl<T: OutboxBacklogInspectionRepository + OutboxHealthInspectionRepository> OutboxInspection
    for T
{
}
#[derive(Clone)]
pub(crate) struct OutboxState {
    authorizer: Arc<dyn OutboxAuthorizer>,
    inspection: Arc<dyn OutboxInspection>,
}
/// Only global diagnostic routes. Merge explicitly with a partition router if needed.
pub fn outbox_inspection_router(
    authorizer: Arc<dyn OutboxAuthorizer>,
    inspection: Arc<dyn OutboxInspection>,
) -> Router {
    finish(
        routes(),
        OutboxState {
            authorizer,
            inspection,
        },
    )
}
pub(crate) fn routes() -> OpenApiRouter<OutboxState> {
    OpenApiRouter::new()
        .routes(routes!(unpublished).layer(Extension(OutboxOperation::ListUnpublished)))
        .routes(routes!(health).layer(Extension(OutboxOperation::InspectHealth)))
}
struct AuthorizedOutbox;
impl FromRequestParts<OutboxState> for AuthorizedOutbox {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &OutboxState,
    ) -> Result<Self, Self::Rejection> {
        async {
            let operation = *parts
                .extensions
                .get::<OutboxOperation>()
                .ok_or_else(ApiError::inconsistent)?;
            let bearer = bearer_credential(&parts.headers)?;
            state.authorizer.authorize_outbox(bearer, operation).await?;
            if let Some(query) = parts.uri.query() {
                crate::parameters::validate_encoding(query)?;
            }
            Ok::<_, ApiError>(Self)
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct BacklogQuery {
    #[param(minimum = 1, maximum = 100, default = 50, nullable = false)]
    limit: Option<u16>,
    /// Supply with after_delivery_id. RFC 3339 at microsecond precision; no rounding.
    #[param(format = "date-time", nullable = false)]
    after_created_at: Option<String>,
    /// Supply with after_created_at. Exclusive tie-breaker from the returned cursor.
    #[param(min_length = 1, max_length = 255, nullable = false)]
    after_delivery_id: Option<String>,
}
fn cursor_time(value: &str) -> Result<SystemTime, ApiError> {
    // Chrono discards digits beyond nanoseconds, so check the original
    // fraction before parsing. Extra zeroes preserve the same boundary.
    if let Some((_, fraction)) = value.split_once('.')
        && fraction
            .bytes()
            .take_while(u8::is_ascii_digit)
            .skip(6)
            .any(|digit| digit != b'0')
    {
        return Err(ApiError::invalid());
    }
    let date = DateTime::parse_from_rfc3339(value).map_err(|_| ApiError::invalid())?;
    // Leap seconds and fractional precision below PostgreSQL microseconds cannot
    // round-trip safely as keyset cursor values.
    if date.timestamp_subsec_nanos() >= 1_000_000_000
        || !date.timestamp_subsec_nanos().is_multiple_of(1000)
    {
        return Err(ApiError::invalid());
    }
    Ok(date.with_timezone(&Utc).into())
}
#[utoipa::path(
    get, path="/v1/outbox/unpublished", operation_id="listUnpublishedDeliveries", tag="Outbox",
    summary="Browse unpublished outbox deliveries", description="Global permission ListUnpublished required. Body-free metadata ordered by creation time and delivery ID. A full-page cursor may lead to an empty page; separate snapshots can change membership. Never reserves or authorizes publication.",
    params(BacklogQuery), responses(
        (status=200, description="Read-only bounded observation.", body=dto::OutboxBacklog),
        (status=400, description="Invalid query or cursor.", body=dto::ErrorResponse),
        (status=401, description="Missing or invalid Bearer credential.", body=dto::ErrorResponse),
        (status=403, description="Global operation denied.", body=dto::ErrorResponse),
        (status=500, description="Inconsistent stored or adapter state.", body=dto::ErrorResponse),
        (status=503, description="Authorization or repository unavailable.", body=dto::ErrorResponse),
    )
)]
async fn unpublished(
    _: AuthorizedOutbox,
    State(state): State<OutboxState>,
    query: Result<Query<BacklogQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::OutboxBacklog>, ApiError> {
    let Query(q) = query.map_err(|_| ApiError::invalid())?;
    let after = match (q.after_created_at, q.after_delivery_id) {
        (None, None) => None,
        (Some(time), Some(id)) => Some(OutboxBacklogCursor {
            created_at: cursor_time(&time)?,
            delivery_id: DeliveryId::new(id).map_err(|_| ApiError::invalid())?,
        }),
        _ => return Err(ApiError::invalid()),
    };
    let page =
        OutboxBacklogPage::new(after, q.limit.unwrap_or(50)).map_err(|_| ApiError::invalid())?;
    let deliveries = state.inspection.unpublished_deliveries(&page).await?;
    if deliveries.len() > usize::from(page.limit()) {
        return Err(ApiError::inconsistent());
    }
    let after = page
        .after
        .as_ref()
        .map(|c| (c.created_at, c.delivery_id.as_str()));
    let mut previous_time = after.map(|(time, _)| time);
    let mut seen = std::collections::HashSet::new();
    for delivery in &deliveries {
        let key = (delivery.created_at, delivery.id.as_str());
        // PostgreSQL owns the ID tie-breaker collation; do not impose Rust
        // string ordering on equal-time IDs from an application adapter.
        if Some(key) == after
            || previous_time.is_some_and(|time| delivery.created_at < time)
            || !seen.insert(delivery.id.as_str())
            || delivery.published_at.is_some()
            || delivery.publication_state == DeliveryPublicationState::Published
        {
            return Err(ApiError::inconsistent());
        }
        previous_time = Some(delivery.created_at);
    }
    let next_after = if deliveries.len() == usize::from(page.limit()) {
        let last = deliveries.last().ok_or_else(ApiError::inconsistent)?;
        let created_at = timestamp(last.created_at)?;
        cursor_time(&created_at).map_err(|_| ApiError::inconsistent())?;
        Some(dto::OutboxCursor {
            created_at,
            delivery_id: last.id.to_string(),
        })
    } else {
        None
    };
    Ok(Json(dto::OutboxBacklog {
        deliveries: deliveries
            .iter()
            .map(job_views::delivery)
            .collect::<Result<_, _>>()?,
        next_after,
    }))
}
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
struct HealthQuery {
    #[param(minimum = 1, maximum = 1000, default = 100, nullable = false)]
    limit: Option<u16>,
}
#[utoipa::path(
    get, path="/v1/outbox/health", operation_id="inspectOutboxHealth", tag="Outbox",
    summary="Inspect bounded outbox backlog health", description="Global permission InspectHealth required. Counts classify only a bounded oldest prefix. Incomplete samples are not global totals; zero ready count does not prove publisher idleness. No publication authority.",
    params(HealthQuery), responses(
        (status=200, description="Read-only bounded observation.", body=dto::OutboxHealth),
        (status=400, description="Invalid query or cursor.", body=dto::ErrorResponse),
        (status=401, description="Missing or invalid Bearer credential.", body=dto::ErrorResponse),
        (status=403, description="Global operation denied.", body=dto::ErrorResponse),
        (status=500, description="Inconsistent stored or adapter state.", body=dto::ErrorResponse),
        (status=503, description="Authorization or repository unavailable.", body=dto::ErrorResponse),
    )
)]
async fn health(
    _: AuthorizedOutbox,
    State(state): State<OutboxState>,
    query: Result<Query<HealthQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<dto::OutboxHealth>, ApiError> {
    let Query(q) = query.map_err(|_| ApiError::invalid())?;
    let limit = OutboxHealthLimit::new(q.limit.unwrap_or(100)).map_err(|_| ApiError::invalid())?;
    let h = state.inspection.backlog_health(limit).await?;
    Ok(Json(health_view(&h, limit)?))
}
pub(crate) fn health_view(
    h: &OutboxBacklogHealth,
    limit: OutboxHealthLimit,
) -> Result<dto::OutboxHealth, ApiError> {
    if h.sampled_count > limit.get()
        || (!h.complete && h.sampled_count != limit.get())
        || (h.sampled_count == 0) != h.oldest_created_at.is_none()
        || u32::from(h.ready_to_claim)
            + u32::from(h.not_yet_eligible)
            + u32::from(h.claimed)
            + u32::from(h.generation_exhausted)
            != u32::from(h.sampled_count)
    {
        return Err(ApiError::inconsistent());
    }
    Ok(dto::OutboxHealth {
        sample_limit: limit.get(),
        observed_at: timestamp(h.observed_at)?,
        sampled_count: h.sampled_count,
        complete: h.complete,
        oldest_created_at: optional_time(h.oldest_created_at)?,
        ready_to_claim: h.ready_to_claim,
        not_yet_eligible: h.not_yet_eligible,
        claimed: h.claimed,
        generation_exhausted: h.generation_exhausted,
    })
}
