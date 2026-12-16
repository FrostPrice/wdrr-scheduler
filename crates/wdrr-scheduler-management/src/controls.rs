use crate::dto::ApiErrorCode as Code;
use crate::openapi::{MAX_BODY_BYTES, ManagementApiProfile, registered_routes};
use crate::parameters::PartitionPath;
use crate::parameters::QueuePath;
use crate::{
    ManagementAuthorizer, ManagementInspection, ManagementOperation as Op, dto,
    error::ApiError,
    router::{ApiState, AuthorizedPartition, finish, positive_integer},
    views,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::StatusCode,
};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeOwned, MapAccess, Visitor, value::MapAccessDeserializer},
};
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};

use std::{num::NonZeroU32, sync::Arc, time::Duration};
use wdrr_scheduler_core::*;

/// Explicit application-owned repositories; HTTP handlers do not own transactions.
pub struct ManagementControls {
    pub pause: Arc<dyn PartitionPauseRepository>,
    pub drain: Arc<dyn PartitionDrainRepository>,
    pub hold: Arc<dyn QueueHoldRepository>,
    pub weight: Arc<dyn QueueWeightRepository>,
    pub provider_rate: Arc<dyn ProviderRateRepository>,
    pub provider_concurrency: Arc<dyn ProviderConcurrencyRepository>,
    pub unstarted_capacity: Arc<dyn UnstartedCapacityRepository>,
    /// Audited alias commands for existing provider partitions and user queues.
    pub display_alias: Arc<dyn DisplayAliasRepository>,
}
/// Initial partition API. The application supplies authorization, adapters, and hosting.
pub fn partition_management_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
) -> Router {
    build_router(authorizer, inspection, controls, None, None, None)
}
/// Partition controls and reads, including explicitly enabled scoped job history.
pub fn partition_management_router_with_jobs(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: Arc<dyn ScopedJobInspectionRepository>,
) -> Router {
    build_router(authorizer, inspection, controls, Some(jobs), None, None)
}
/// Explicit application-owned adapters for job inspection and readiness overrides.
pub struct JobManagementRepositories {
    pub inspection: Arc<dyn ScopedJobInspectionRepository>,
    pub retry_wake: Arc<dyn ScopedRetryWakeRepository>,
}
/// Partition and job reads/controls, with a separately authorized retry-wake route.
pub fn partition_management_router_with_job_controls(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: JobManagementRepositories,
) -> Router {
    build_router(
        authorizer,
        inspection,
        controls,
        Some(jobs.inspection),
        Some(jobs.retry_wake),
        None,
    )
}
fn build_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: Option<Arc<dyn ScopedJobInspectionRepository>>,
    retry_wake: Option<Arc<dyn ScopedRetryWakeRepository>>,
    lifecycle: Option<Arc<crate::JobLifecycleControls>>,
) -> Router {
    let profile = if lifecycle.is_some() {
        ManagementApiProfile::PartitionManagementWithJobLifecycle
    } else if retry_wake.is_some() {
        ManagementApiProfile::PartitionManagementWithJobControls
    } else if jobs.is_some() {
        ManagementApiProfile::PartitionManagementWithJobs
    } else {
        ManagementApiProfile::PartitionManagement
    };
    let router = registered_routes(profile);
    finish(
        router.layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        ApiState {
            authorizer,
            inspection,
            controls: Some(Arc::new(controls)),
            jobs,
            retry_wake,
            lifecycle,
        },
    )
}
pub(crate) fn write_routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(set_pause).layer(Extension(Op::SetPause)))
        .routes(routes!(set_drain).layer(Extension(Op::SetDrain)))
        .routes(routes!(set_hold).layer(Extension(Op::SetQueueHold)))
        .routes(routes!(set_weight).layer(Extension(Op::SetQueueWeight)))
        .routes(routes!(set_provider_rate).layer(Extension(Op::SetProviderRate)))
        .routes(routes!(set_concurrency).layer(Extension(Op::SetProviderConcurrency)))
        .routes(routes!(set_unstarted_capacity).layer(Extension(Op::SetUnstartedCapacity)))
        .merge(crate::display_alias::routes())
}
// Derived structs also accept positional arrays. Forward the original map
// directly to the DTO so duplicate keys remain visible to its deserializer.
struct JsonObject<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = JsonObject<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(JsonObject)
            }
        }
        deserializer.deserialize_map(ObjectVisitor(std::marker::PhantomData))
    }
}

pub(crate) async fn body<T: DeserializeOwned, S: Send + Sync>(
    request: Request,
    state: &S,
) -> Result<T, ApiError> {
    Json::<JsonObject<T>>::from_request(request, state)
        .await
        .map(|Json(JsonObject(v))| v)
        .map_err(|e| match e.status() {
            StatusCode::PAYLOAD_TOO_LARGE => {
                ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, Code::PayloadTooLarge)
            }
            StatusCode::UNSUPPORTED_MEDIA_TYPE => ApiError::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                Code::UnsupportedMediaType,
            ),
            _ => ApiError::invalid(),
        })
}
fn reason(value: String) -> Result<ErrorCode, ApiError> {
    ErrorCode::new(value).map_err(|_| ApiError::invalid())
}
fn limit(value: u32) -> Result<NonZeroU32, ApiError> {
    NonZeroU32::new(value)
        .filter(|n| n.get() <= i32::MAX as u32)
        .ok_or_else(ApiError::invalid)
}
fn policy_error(e: PolicyControlError) -> ApiError {
    match e {
        PolicyControlError::InconsistentState => ApiError::inconsistent(),
        PolicyControlError::Unavailable => ApiError::unavailable(),
    }
}
fn rate_policy(p: ProviderRateSnapshot) -> Result<dto::RatePolicy, ApiError> {
    Ok(dto::RatePolicy {
        start_interval_us: views::interval(p.rate.start_interval())?,
        version: p.version.to_string(),
        last_authorized_start_at: views::optional_time(p.last_authorized_start_at)?,
        next_slot_at: views::optional_time(p.next_slot_at)?,
    })
}
fn capacity_policy(
    max_in_flight: NonZeroU32,
    max_unstarted: NonZeroU32,
    in_flight: u32,
    unstarted: u32,
    version: u64,
) -> dto::CapacityPolicy {
    dto::CapacityPolicy {
        max_in_flight: max_in_flight.get(),
        max_unstarted: max_unstarted.get(),
        in_flight,
        unstarted,
        version: version.to_string(),
    }
}
fn rate_outcome(changed: bool, policy: dto::RatePolicy) -> dto::RateOutcome {
    dto::RateOutcome {
        outcome: dto::ChangeState::from_changed(changed),
        policy,
    }
}
fn capacity_outcome(changed: bool, policy: dto::CapacityPolicy) -> dto::CapacityOutcome {
    dto::CapacityOutcome {
        outcome: dto::ChangeState::from_changed(changed),
        policy,
    }
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/pause", operation_id = "setPartitionPause",
    tag = "Partitions", summary = "Pause or resume an active/paused partition",
    description = "Pause or resume an active/paused partition",
    params(PartitionPath),
    request_body(content = dto::PauseRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::PauseRequest { paused: true,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_pause(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::PauseRequest = body(request, &state).await?;
        let cmd = PartitionPauseCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            paused: b.paused,
        };
        match ports.pause.set_paused(&cmd).await.map_err(policy_error)? {
            PartitionPauseOutcome::Changed => dto::Outcome::new(true),
            PartitionPauseOutcome::AlreadyInRequestedState => dto::Outcome::new(false),
            PartitionPauseOutcome::NotFound => return Err(ApiError::missing()),
            PartitionPauseOutcome::Draining => {
                return Err(ApiError::conflict(Code::PartitionDraining));
            }
        }
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/drain", operation_id = "setPartitionDrain",
    tag = "Partitions", summary = "Enter or stop drain mode",
    description = "Enter or stop drain mode",
    params(PartitionPath),
    request_body(content = dto::DrainRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::DrainRequest { draining: true,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_drain(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::DrainRequest = body(request, &state).await?;
        let cmd = PartitionDrainCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            draining: b.draining,
        };
        match ports.drain.set_draining(&cmd).await.map_err(policy_error)? {
            PartitionDrainOutcome::Changed => dto::Outcome::new(true),
            PartitionDrainOutcome::AlreadyInRequestedState => dto::Outcome::new(false),
            PartitionDrainOutcome::NotFound => return Err(ApiError::missing()),
            PartitionDrainOutcome::Paused => {
                return Err(ApiError::conflict(Code::PartitionPaused));
            }
        }
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/hold", operation_id = "setQueueHold",
    tag = "Queues", summary = "Hold or release one FIFO",
    description = "Hold or release one FIFO",
    params(QueuePath),
    request_body(content = dto::HoldRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::HoldRequest { held: true,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_hold(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::HoldRequest = body(request, &state).await?;
        let cmd = QueueHoldCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            effective_user: auth.target.effective_user.ok_or_else(ApiError::invalid)?,
        };
        match ports
            .hold
            .set_held(&cmd, b.held)
            .await
            .map_err(|_| ApiError::unavailable())?
        {
            QueueHoldOutcome::Changed => dto::Outcome::new(true),
            QueueHoldOutcome::AlreadyInRequestedState => dto::Outcome::new(false),
            QueueHoldOutcome::NotFound => return Err(ApiError::missing()),
        }
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/weight", operation_id = "setQueueWeight",
    tag = "Queues", summary = "Change weight without minting credit",
    description = "Change weight without minting credit",
    params(QueuePath),
    request_body(content = dto::WeightRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::WeightRequest { weight: 2,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_weight(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::WeightRequest = body(request, &state).await?;
        let weight = Weight::new(limit(b.weight)?.get()).map_err(|_| ApiError::invalid())?;
        let cmd = QueueWeightCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            effective_user: auth.target.effective_user.ok_or_else(ApiError::invalid)?,
            weight,
        };
        match ports.weight.set_weight(&cmd).await.map_err(policy_error)? {
            QueueWeightOutcome::Changed { .. } => dto::Outcome::new(true),
            QueueWeightOutcome::AlreadyInRequestedState => dto::Outcome::new(false),
            QueueWeightOutcome::NotFound => return Err(ApiError::missing()),
            QueueWeightOutcome::ExceedsMaximum { maximum } => {
                return Err(ApiError::conflict(Code::ExceedsMaximumWeight)
                    .details(dto::ErrorDetails::maximum(maximum.get())));
            }
        }
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/provider-rate", operation_id = "setProviderRate",
    tag = "Provider rate limits", summary = "Change provider start spacing conservatively",
    description = "Change provider start spacing conservatively",
    params(PartitionPath),
    request_body(content = dto::ProviderRateRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::ProviderRateRequest { start_interval_us: "1000".into(),reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::RateOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_provider_rate(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::RateOutcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::ProviderRateRequest = body(request, &state).await?;
        let rate = ProviderRateLimit::new(Duration::from_micros(positive_integer(
            &b.start_interval_us,
        )?))
        .map_err(|_| ApiError::invalid())?;
        let cmd = ProviderRateCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            rate,
        };
        match ports
            .provider_rate
            .set_provider_rate(&cmd)
            .await
            .map_err(|e| match e {
                ProviderRateError::InvalidInterval => ApiError::invalid(),
                ProviderRateError::VersionExhausted => ApiError::conflict(Code::VersionExhausted),
                ProviderRateError::InconsistentState => ApiError::inconsistent(),
                ProviderRateError::Unavailable => ApiError::unavailable(),
            })? {
            ProviderRateOutcome::Changed(p) => rate_outcome(true, rate_policy(p)?),
            ProviderRateOutcome::AlreadyInRequestedState(p) => rate_outcome(false, rate_policy(p)?),
            ProviderRateOutcome::NotFound => return Err(ApiError::missing()),
        }
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/provider-concurrency", operation_id = "setProviderConcurrency",
    tag = "Partitions", summary = "Change concurrency without revoking reservations",
    description = "Change concurrency without revoking reservations",
    params(PartitionPath),
    request_body(content = dto::ProviderConcurrencyRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::ProviderConcurrencyRequest { max_in_flight: 2,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::CapacityOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_concurrency(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::CapacityOutcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::ProviderConcurrencyRequest = body(request, &state).await?;
        let cmd = ProviderConcurrencyCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            max_in_flight: limit(b.max_in_flight)?,
        };
        let (changed, p) = match ports
            .provider_concurrency
            .set_concurrency(&cmd)
            .await
            .map_err(|e| match e {
                ProviderConcurrencyError::InvalidLimit => ApiError::invalid(),
                ProviderConcurrencyError::VersionExhausted => {
                    ApiError::conflict(Code::VersionExhausted)
                }
                ProviderConcurrencyError::InconsistentState => ApiError::inconsistent(),
                ProviderConcurrencyError::Unavailable => ApiError::unavailable(),
            })? {
            ProviderConcurrencyOutcome::Changed(p) => (true, p),
            ProviderConcurrencyOutcome::AlreadyInRequestedState(p) => (false, p),
            ProviderConcurrencyOutcome::NotFound => return Err(ApiError::missing()),
            ProviderConcurrencyOutcome::BelowUnstartedCap { .. } => {
                return Err(ApiError::conflict(Code::BelowUnstartedCap));
            }
        };
        capacity_outcome(
            changed,
            capacity_policy(
                p.max_in_flight,
                p.max_unstarted,
                p.in_flight,
                p.unstarted,
                p.version,
            ),
        )
    };
    Ok(Json(result))
}
#[utoipa::path(
    put, path = "/v1/partitions/{namespace}/{tenant}/{provider}/unstarted-capacity", operation_id = "setUnstartedCapacity",
    tag = "Partitions", summary = "Change unstarted cap within current reservations",
    description = "Change unstarted cap within current reservations",
    params(PartitionPath),
    request_body(content = dto::UnstartedCapacityRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::UnstartedCapacityRequest { max_unstarted: 1,reason: "maintenance".into() })),
    responses(
        (status = 200, description = "Committed observation or successful desired-state setter.", body = dto::CapacityOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn set_unstarted_capacity(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::CapacityOutcome>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = {
        let b: dto::UnstartedCapacityRequest = body(request, &state).await?;
        let cmd = UnstartedCapacityCommand {
            partition,
            actor,
            reason: reason(b.reason)?,
            max_unstarted: limit(b.max_unstarted)?,
        };
        let (changed, p) = match ports
            .unstarted_capacity
            .set_unstarted_capacity(&cmd)
            .await
            .map_err(|e| match e {
                UnstartedCapacityError::InvalidLimit => ApiError::invalid(),
                UnstartedCapacityError::VersionExhausted => {
                    ApiError::conflict(Code::VersionExhausted)
                }
                UnstartedCapacityError::InconsistentState => ApiError::inconsistent(),
                UnstartedCapacityError::Unavailable => ApiError::unavailable(),
            })? {
            UnstartedCapacityOutcome::Changed(p) => (true, p),
            UnstartedCapacityOutcome::AlreadyInRequestedState(p) => (false, p),
            UnstartedCapacityOutcome::NotFound => return Err(ApiError::missing()),
            UnstartedCapacityOutcome::AboveProviderConcurrency { maximum } => {
                return Err(ApiError::conflict(Code::ExceedsProviderConcurrency)
                    .details(dto::ErrorDetails::maximum(maximum.get())));
            }
            UnstartedCapacityOutcome::BelowCurrentReservations { unstarted } => {
                return Err(ApiError::conflict(Code::UnstartedCapacityBusy)
                    .details(dto::ErrorDetails::unstarted(unstarted)));
            }
        };
        capacity_outcome(
            changed,
            capacity_policy(
                p.max_in_flight,
                p.max_unstarted,
                p.in_flight,
                p.unstarted,
                p.version,
            ),
        )
    };
    Ok(Json(result))
}

/// Explicitly enables cancellation/expiry in addition to existing job controls.
/// Applications own terminal event encoding and outbox body limits.
pub fn partition_management_router_with_job_lifecycle(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: JobManagementRepositories,
    lifecycle: crate::JobLifecycleControls,
) -> Router {
    build_router(
        authorizer,
        inspection,
        controls,
        Some(jobs.inspection),
        Some(jobs.retry_wake),
        Some(Arc::new(lifecycle)),
    )
}
