use crate::{
    ManagementAuthorizer, ManagementInspection, ManagementOperation as Op,
    error::ApiError,
    router::{ApiState, AuthorizedPartition, ROOT, finish, positive_integer, read_routes},
    views,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::StatusCode,
    routing::put,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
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
}
/// Initial partition API. The application supplies authorization, adapters, and hosting.
pub fn partition_management_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
) -> Router {
    build_router(authorizer, inspection, controls, None, None)
}
/// Partition controls and reads, including explicitly enabled scoped job history.
pub fn partition_management_router_with_jobs(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: Arc<dyn ScopedJobInspectionRepository>,
) -> Router {
    build_router(authorizer, inspection, controls, Some(jobs), None)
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
    )
}
fn build_router(
    authorizer: Arc<dyn ManagementAuthorizer>,
    inspection: Arc<dyn ManagementInspection>,
    controls: ManagementControls,
    jobs: Option<Arc<dyn ScopedJobInspectionRepository>>,
    retry_wake: Option<Arc<dyn ScopedRetryWakeRepository>>,
) -> Router {
    let mut router = read_routes();
    if jobs.is_some() {
        router = router.merge(crate::jobs::read_routes());
    }
    if retry_wake.is_some() {
        router = router.merge(crate::retry_wake::routes());
    }
    for (suffix, operation) in [
        ("/pause", Op::SetPause),
        ("/drain", Op::SetDrain),
        ("/queues/{effective_user}/hold", Op::SetQueueHold),
        ("/queues/{effective_user}/weight", Op::SetQueueWeight),
        ("/provider-rate", Op::SetProviderRate),
        ("/provider-concurrency", Op::SetProviderConcurrency),
        ("/unstarted-capacity", Op::SetUnstartedCapacity),
    ] {
        router = router.route(
            &format!("{ROOT}{suffix}"),
            put(mutate).layer(Extension(operation)),
        );
    }
    finish(
        router.layer(DefaultBodyLimit::max(4096)),
        ApiState {
            authorizer,
            inspection,
            controls: Some(Arc::new(controls)),
            jobs,
            retry_wake,
        },
    )
}
macro_rules! body {
    ($name:ident,$field:ident,$ty:ty) => {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct $name {
            $field: $ty,
            reason: String,
        }
    };
}
body!(Pause, paused, bool);
body!(Drain, draining, bool);
body!(Hold, held, bool);
body!(WeightBody, weight, u32);
body!(Rate, start_interval_us, String);
body!(Concurrency, max_in_flight, u32);
body!(Unstarted, max_unstarted, u32);
pub(crate) async fn body<T: DeserializeOwned>(
    request: Request,
    state: &ApiState,
) -> Result<T, ApiError> {
    Json::<T>::from_request(request, state)
        .await
        .map(|Json(v)| v)
        .map_err(|e| match e.status() {
            StatusCode::PAYLOAD_TOO_LARGE => {
                ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
            }
            StatusCode::UNSUPPORTED_MEDIA_TYPE => {
                ApiError::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type")
            }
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
fn outcome(changed: bool) -> Value {
    json!({"outcome":if changed {"changed"}else{"already_in_requested_state"}})
}
fn with_policy(changed: bool, policy: Value) -> Value {
    let mut value = outcome(changed);
    value["policy"] = policy;
    value
}
fn policy_error(e: PolicyControlError) -> ApiError {
    match e {
        PolicyControlError::InconsistentState => ApiError::inconsistent(),
        PolicyControlError::Unavailable => ApiError::unavailable(),
    }
}
fn rate_policy(p: ProviderRateSnapshot) -> Result<Value, ApiError> {
    Ok(
        json!({"start_interval_us":views::interval(p.rate.start_interval())?,"version":p.version.to_string(),"last_authorized_start_at":views::optional_time(p.last_authorized_start_at)?,"next_slot_at":views::optional_time(p.next_slot_at)?}),
    )
}
fn capacity_policy(
    max_in_flight: NonZeroU32,
    max_unstarted: NonZeroU32,
    in_flight: u32,
    unstarted: u32,
    version: u64,
) -> Value {
    json!({"max_in_flight":max_in_flight.get(),"max_unstarted":max_unstarted.get(),"in_flight":in_flight,"unstarted":unstarted,"version":version.to_string()})
}
async fn mutate(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<Value>, ApiError> {
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let partition = auth.target.partition;
    let actor = auth.actor;
    let result = match auth.target.operation {
        Op::SetPause => {
            let b: Pause = body(request, &state).await?;
            let cmd = PartitionPauseCommand {
                partition,
                actor,
                reason: reason(b.reason)?,
                paused: b.paused,
            };
            match ports.pause.set_paused(&cmd).await.map_err(policy_error)? {
                PartitionPauseOutcome::Changed => outcome(true),
                PartitionPauseOutcome::AlreadyInRequestedState => outcome(false),
                PartitionPauseOutcome::NotFound => return Err(ApiError::missing()),
                PartitionPauseOutcome::Draining => {
                    return Err(ApiError::conflict("partition_draining"));
                }
            }
        }
        Op::SetDrain => {
            let b: Drain = body(request, &state).await?;
            let cmd = PartitionDrainCommand {
                partition,
                actor,
                reason: reason(b.reason)?,
                draining: b.draining,
            };
            match ports.drain.set_draining(&cmd).await.map_err(policy_error)? {
                PartitionDrainOutcome::Changed => outcome(true),
                PartitionDrainOutcome::AlreadyInRequestedState => outcome(false),
                PartitionDrainOutcome::NotFound => return Err(ApiError::missing()),
                PartitionDrainOutcome::Paused => {
                    return Err(ApiError::conflict("partition_paused"));
                }
            }
        }
        Op::SetQueueHold => {
            let b: Hold = body(request, &state).await?;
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
                QueueHoldOutcome::Changed => outcome(true),
                QueueHoldOutcome::AlreadyInRequestedState => outcome(false),
                QueueHoldOutcome::NotFound => return Err(ApiError::missing()),
            }
        }
        Op::SetQueueWeight => {
            let b: WeightBody = body(request, &state).await?;
            let weight = Weight::new(limit(b.weight)?.get()).map_err(|_| ApiError::invalid())?;
            let cmd = QueueWeightCommand {
                partition,
                actor,
                reason: reason(b.reason)?,
                effective_user: auth.target.effective_user.ok_or_else(ApiError::invalid)?,
                weight,
            };
            match ports.weight.set_weight(&cmd).await.map_err(policy_error)? {
                QueueWeightOutcome::Changed { .. } => outcome(true),
                QueueWeightOutcome::AlreadyInRequestedState => outcome(false),
                QueueWeightOutcome::NotFound => return Err(ApiError::missing()),
                QueueWeightOutcome::ExceedsMaximum { maximum } => {
                    return Err(ApiError::conflict("exceeds_maximum_weight")
                        .details(json!({"maximum":maximum.get()})));
                }
            }
        }
        Op::SetProviderRate => {
            let b: Rate = body(request, &state).await?;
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
                    ProviderRateError::VersionExhausted => ApiError::conflict("version_exhausted"),
                    ProviderRateError::InconsistentState => ApiError::inconsistent(),
                    ProviderRateError::Unavailable => ApiError::unavailable(),
                })? {
                ProviderRateOutcome::Changed(p) => with_policy(true, rate_policy(p)?),
                ProviderRateOutcome::AlreadyInRequestedState(p) => {
                    with_policy(false, rate_policy(p)?)
                }
                ProviderRateOutcome::NotFound => return Err(ApiError::missing()),
            }
        }
        Op::SetProviderConcurrency => {
            let b: Concurrency = body(request, &state).await?;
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
                        ApiError::conflict("version_exhausted")
                    }
                    ProviderConcurrencyError::InconsistentState => ApiError::inconsistent(),
                    ProviderConcurrencyError::Unavailable => ApiError::unavailable(),
                })? {
                ProviderConcurrencyOutcome::Changed(p) => (true, p),
                ProviderConcurrencyOutcome::AlreadyInRequestedState(p) => (false, p),
                ProviderConcurrencyOutcome::NotFound => return Err(ApiError::missing()),
                ProviderConcurrencyOutcome::BelowUnstartedCap { .. } => {
                    return Err(ApiError::conflict("below_unstarted_cap"));
                }
            };
            with_policy(
                changed,
                capacity_policy(
                    p.max_in_flight,
                    p.max_unstarted,
                    p.in_flight,
                    p.unstarted,
                    p.version,
                ),
            )
        }
        Op::SetUnstartedCapacity => {
            let b: Unstarted = body(request, &state).await?;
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
                        ApiError::conflict("version_exhausted")
                    }
                    UnstartedCapacityError::InconsistentState => ApiError::inconsistent(),
                    UnstartedCapacityError::Unavailable => ApiError::unavailable(),
                })? {
                UnstartedCapacityOutcome::Changed(p) => (true, p),
                UnstartedCapacityOutcome::AlreadyInRequestedState(p) => (false, p),
                UnstartedCapacityOutcome::NotFound => return Err(ApiError::missing()),
                UnstartedCapacityOutcome::AboveProviderConcurrency { maximum } => {
                    return Err(ApiError::conflict("exceeds_provider_concurrency")
                        .details(json!({"maximum":maximum.get()})));
                }
                UnstartedCapacityOutcome::BelowCurrentReservations { unstarted } => {
                    return Err(ApiError::conflict("unstarted_capacity_busy")
                        .details(json!({"unstarted":unstarted})));
                }
            };
            with_policy(
                changed,
                capacity_policy(
                    p.max_in_flight,
                    p.max_unstarted,
                    p.in_flight,
                    p.unstarted,
                    p.version,
                ),
            )
        }
        _ => return Err(ApiError::inconsistent()),
    };
    Ok(Json(result))
}
