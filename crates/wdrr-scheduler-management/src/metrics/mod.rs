//! Fixed-family, bounded Prometheus observations with independent global access.
mod exposition;
mod recovery;
use crate::{
    AuthorizationFuture, auth::bearer_credential, eligibility::eligibility_view, error::ApiError,
    outbox::health_view, router::finish, views,
};
use axum::{
    Router,
    extract::{FromRequestParts, State},
    http::{header::CONTENT_TYPE, request::Parts},
    response::{IntoResponse, Response},
};
use exposition::Exposition;
pub use recovery::{RecoveryBatchMetrics, RecoveryMetrics, RecoveryMetricsSnapshot};
use std::{sync::Arc, time::SystemTime};
use utoipa_axum::{router::OpenApiRouter, routes};
use wdrr_scheduler_core::*;

/// Grant visibility across configured partitions, the entire database outbox,
/// and shared process-local recovery observations (possibly from other partitions).
/// Other management, outbox, or capacity permissions do not imply this grant.
pub trait MetricsAuthorizer: Send + Sync {
    fn authorize_metrics<'a>(&'a self, bearer: &'a str) -> AuthorizationFuture<'a>;
}
pub trait MetricsInspection:
    PartitionHealthInspectionRepository
    + PartitionEligibilityInspectionRepository
    + OutboxHealthInspectionRepository
{
}
impl<
    T: PartitionHealthInspectionRepository
        + PartitionEligibilityInspectionRepository
        + OutboxHealthInspectionRepository,
> MetricsInspection for T
{
}
#[derive(Debug, Clone)]
pub struct MetricsPartition {
    pub label: String,
    pub partition: PartitionKey,
}
#[derive(Debug, Clone)]
pub struct MetricsSettings {
    partitions: Vec<MetricsPartition>,
    eligibility_limit: EligibilityLimit,
    outbox_limit: OutboxHealthLimit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricsSettingsError {
    TooManyTargets,
    InvalidLabel,
    DuplicateTarget,
}
impl std::fmt::Display for MetricsSettingsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid bounded metrics target configuration")
    }
}
impl std::error::Error for MetricsSettingsError {}
impl MetricsSettings {
    pub const MAX_TARGETS: usize = 16;
    pub fn new(
        partitions: Vec<MetricsPartition>,
        eligibility_limit: EligibilityLimit,
        outbox_limit: OutboxHealthLimit,
    ) -> Result<Self, MetricsSettingsError> {
        if partitions.len() > Self::MAX_TARGETS {
            return Err(MetricsSettingsError::TooManyTargets);
        }
        for (i, p) in partitions.iter().enumerate() {
            if p.label.is_empty()
                || p.label.len() > 32
                || !p.label.as_bytes()[0].is_ascii_alphabetic()
                || !p
                    .label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(MetricsSettingsError::InvalidLabel);
            }
            if partitions[..i]
                .iter()
                .any(|old| old.label == p.label || old.partition == p.partition)
            {
                return Err(MetricsSettingsError::DuplicateTarget);
            }
        }
        Ok(Self {
            partitions,
            eligibility_limit,
            outbox_limit,
        })
    }
}
#[derive(Clone)]
pub(crate) struct MetricsState {
    authorizer: Arc<dyn MetricsAuthorizer>,
    inspection: Arc<dyn MetricsInspection>,
    settings: MetricsSettings,
    recovery: Arc<RecoveryMetrics>,
}
/// Install the global metrics route with fixed targets/budgets and shared local counters.
pub fn operational_metrics_router(
    authorizer: Arc<dyn MetricsAuthorizer>,
    inspection: Arc<dyn MetricsInspection>,
    settings: MetricsSettings,
    recovery: Arc<RecoveryMetrics>,
) -> Router {
    finish(
        routes(),
        MetricsState {
            authorizer,
            inspection,
            settings,
            recovery,
        },
    )
}
pub(crate) fn routes() -> OpenApiRouter<MetricsState> {
    OpenApiRouter::new().routes(routes!(scrape))
}
struct AuthorizedMetrics;
impl FromRequestParts<MetricsState> for AuthorizedMetrics {
    type Rejection = Response;
    async fn from_request_parts(parts: &mut Parts, state: &MetricsState) -> Result<Self, Response> {
        async {
            let credential = bearer_credential(&parts.headers)?;
            state.authorizer.authorize_metrics(credential).await?;
            if parts.uri.query().is_some_and(|q| !q.is_empty()) {
                return Err(ApiError::invalid());
            }
            Ok::<_, ApiError>(Self)
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
#[utoipa::path(
    get,
    path = "/metrics",
    operation_id = "scrapeOperationalMetrics",
    tag = "Metrics",
    summary = "Scrape bounded operational metrics",
    description = "Independent global MetricsAuthorizer grant covers configured partition aliases and database-wide outbox. Fixed construction-time sample budgets. Text 0.0.4 success; sanitized JSON errors. Incomplete observations remain sampled values. Recovery counters are local returned results, not exact durable totals. Reads have independent observation timestamps and grant no execution or repair authority.",
    responses(
        (status = 200, description = "Prometheus text 0.0.4. Labels are fixed deployment aliases and static categories only.", body = String, content_type = "text/plain"),
        (status = 400, description = "No query parameters accepted.", body = crate::dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = crate::dto::ErrorResponse),
        (status = 403, description = "Global metrics access denied.", body = crate::dto::ErrorResponse),
        (status = 404, description = "Configured partition missing.", body = crate::dto::ErrorResponse),
        (status = 500, description = "Inconsistent adapter observation.", body = crate::dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = crate::dto::ErrorResponse)
    )
)]
async fn scrape(
    _: AuthorizedMetrics,
    State(state): State<MetricsState>,
) -> Result<Response, ApiError> {
    let mut out = Exposition::default();
    for target in &state.settings.partitions {
        let h = state
            .inspection
            .partition_health(&target.partition)
            .await?
            .ok_or_else(ApiError::missing)?;
        let p = &h.partition;
        if p.key != target.partition
            || p.max_pending == 0
            || p.max_user_pending == 0
            || p.max_in_flight == 0
            || p.max_unstarted == 0
            || p.max_unstarted > p.max_in_flight
            || p.unstarted > p.max_unstarted
            || p.unstarted > p.in_flight
        {
            return Err(ApiError::inconsistent());
        }
        let coordinator_status = match (&h.coordinator_owner, p.coordinator_expires_at) {
            (None, None) => CoordinatorStatus::Unowned,
            (Some(_), Some(expiry)) if p.coordinator_fence.is_some() => {
                if expiry > h.observed_at {
                    CoordinatorStatus::Live
                } else {
                    CoordinatorStatus::Expired
                }
            }
            _ => return Err(ApiError::inconsistent()),
        };
        if h.coordinator_status != coordinator_status
            || h.provider_start_interval.is_zero()
            || h.provider_rate_version == 0
            || h.provider_concurrency_version == 0
            || h.unstarted_capacity_version == 0
        {
            return Err(ApiError::inconsistent());
        }
        views::health(&h)?;
        let labels = format!("target=\"{}\"", target.label);
        out.gauge(
            "wdrr_partition_pending_jobs",
            "Stored pending jobs; not reconciled.",
            &labels,
            p.pending_count,
        );
        out.gauge(
            "wdrr_partition_pending_limit",
            "Configured pending ceiling.",
            &labels,
            p.max_pending,
        );
        out.gauge(
            "wdrr_partition_leased_jobs",
            "Stored leased reservations, including expired leases.",
            &labels,
            p.in_flight,
        );
        out.gauge(
            "wdrr_partition_lease_limit",
            "Configured lease ceiling; existing reservations may exceed it.",
            &labels,
            p.max_in_flight,
        );
        out.gauge(
            "wdrr_partition_unstarted_jobs",
            "Stored unstarted reservations.",
            &labels,
            p.unstarted,
        );
        out.gauge(
            "wdrr_partition_unstarted_limit",
            "Configured unstarted ceiling.",
            &labels,
            p.max_unstarted,
        );
        out.gauge(
            "wdrr_partition_paused",
            "Observed paused mode.",
            &labels,
            u8::from(p.mode == PartitionMode::Paused),
        );
        out.gauge(
            "wdrr_partition_draining",
            "Observed draining mode; not completed drain proof.",
            &labels,
            u8::from(p.mode == PartitionMode::Draining),
        );
        out.gauge(
            "wdrr_partition_coordinator_live",
            "Persisted live coordinator lease; not caller authority.",
            &labels,
            u8::from(h.coordinator_status == CoordinatorStatus::Live),
        );
        out.gauge(
            "wdrr_partition_observation_timestamp_seconds",
            "Database observation time for capacity and lease gauges.",
            &labels,
            epoch(h.observed_at),
        );
        let e = state
            .inspection
            .partition_eligibility(&target.partition, state.settings.eligibility_limit)
            .await?
            .ok_or_else(ApiError::missing)?;
        eligibility_view(&e, state.settings.eligibility_limit)?;
        out.gauge(
            "wdrr_eligibility_sample_limit",
            "Configured queue classification budget.",
            &labels,
            state.settings.eligibility_limit.get(),
        );
        out.gauge(
            "wdrr_eligibility_sampled_queues",
            "Queues classified in the bounded ring prefix.",
            &labels,
            e.sampled_count,
        );
        out.gauge(
            "wdrr_eligibility_sample_complete",
            "One means all stored active queues were sampled.",
            &labels,
            u8::from(e.complete),
        );
        out.gauge(
            "wdrr_eligibility_eligible_queues",
            "Sampled queues without observed blockers; not execution authority.",
            &labels,
            e.eligible_count,
        );
        out.gauge(
            "wdrr_eligibility_observation_timestamp_seconds",
            "Database observation time for eligibility sample.",
            &labels,
            epoch(e.observed_at),
        );
        for block in [
            QueueDispatchBlock::PartitionInactive,
            QueueDispatchBlock::QueueHeld,
            QueueDispatchBlock::Empty,
            QueueDispatchBlock::HeadLeased,
            QueueDispatchBlock::NotYetAvailable,
            QueueDispatchBlock::BusinessDeadline,
            QueueDispatchBlock::CancellationRequested,
            QueueDispatchBlock::ProviderConcurrency,
            QueueDispatchBlock::UnstartedCapacity,
            QueueDispatchBlock::ProviderRate,
            QueueDispatchBlock::UserRate,
            QueueDispatchBlock::UserRatePolicyMismatch,
        ] {
            let name = serde_json::to_value(views::dispatch_block(&block))
                .map_err(|_| ApiError::inconsistent())?;
            let name = name.as_str().ok_or_else(ApiError::inconsistent)?;
            let count = e
                .blockers
                .iter()
                .find(|b| b.blocker == block)
                .map_or(0, |b| b.count);
            out.gauge(
                "wdrr_eligibility_blocked_queues",
                "Sampled blocker counts overlap across reasons.",
                &format!("{labels},reason=\"{name}\""),
                count,
            );
        }
        if let Some(ready) = e.oldest_eligible_ready_at {
            out.gauge(
                "wdrr_eligibility_oldest_ready_age_seconds",
                "Age since sampled eligible persisted readiness, not continuously eligible time.",
                &labels,
                e.observed_at
                    .duration_since(ready)
                    .map_err(|_| ApiError::inconsistent())?
                    .as_secs_f64(),
            );
        }
    }
    let h = state
        .inspection
        .backlog_health(state.settings.outbox_limit)
        .await?;
    health_view(&h, state.settings.outbox_limit)?;
    out.gauge(
        "wdrr_outbox_sample_limit",
        "Configured oldest-prefix delivery budget.",
        "",
        state.settings.outbox_limit.get(),
    );
    out.gauge(
        "wdrr_outbox_sampled_deliveries",
        "Deliveries in the bounded unpublished prefix.",
        "",
        h.sampled_count,
    );
    out.gauge(
        "wdrr_outbox_sample_complete",
        "One means the unpublished backlog sample is complete.",
        "",
        u8::from(h.complete),
    );
    out.gauge(
        "wdrr_outbox_ready_deliveries",
        "Ready deliveries within the sample, not a global total when incomplete.",
        "",
        h.ready_to_claim,
    );
    out.gauge(
        "wdrr_outbox_not_yet_eligible_deliveries",
        "Unclaimed reusable deliveries with a future creation time within the sample.",
        "",
        h.not_yet_eligible,
    );
    out.gauge(
        "wdrr_outbox_claimed_deliveries",
        "Claimed deliveries within the sample.",
        "",
        h.claimed,
    );
    out.gauge(
        "wdrr_outbox_exhausted_deliveries",
        "Generation-exhausted deliveries within the sample.",
        "",
        h.generation_exhausted,
    );
    out.gauge(
        "wdrr_outbox_observation_timestamp_seconds",
        "Database observation time for outbox sample.",
        "",
        epoch(h.observed_at),
    );
    if let Some(oldest) = h.oldest_created_at {
        out.gauge(
            "wdrr_outbox_oldest_age_seconds",
            "Sampled oldest creation age; future timestamps clamp to zero.",
            "",
            h.observed_at
                .duration_since(oldest)
                .unwrap_or_default()
                .as_secs_f64(),
        );
    }
    let local = state.recovery.snapshot();
    for b in local.batches {
        let category = b.category.as_str();
        for (outcome, count) in [("completed", b.completed), ("failed", b.failed)] {
            out.counter(
                "wdrr_recovery_batches_total",
                "Local returned recovery batch results; resets on process restart.",
                &format!("category=\"{category}\",outcome=\"{outcome}\""),
                count,
            );
        }
        out.counter(
            "wdrr_recovery_observed_transitions_total",
            "Transitions returned to this process, not exact durable totals.",
            &format!("category=\"{category}\""),
            b.observed_transitions,
        );
    }
    out.counter(
        "wdrr_recovery_cycle_timeouts_total",
        "Local recovery cycle timeouts; commits may already have occurred.",
        "",
        local.cycle_timeouts,
    );
    Ok((
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        out.finish(),
    )
        .into_response())
}
fn epoch(t: SystemTime) -> f64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_secs_f64(),
        Err(e) => -e.duration().as_secs_f64(),
    }
}
