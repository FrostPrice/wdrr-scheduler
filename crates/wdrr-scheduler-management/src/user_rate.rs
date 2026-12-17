//! Independent exact shared-user policy authorization and desired-state controls.
use crate::{
    AuthorizationFuture,
    auth::bearer_credential,
    controls::body,
    dto::{self, ApiErrorCode},
    error::ApiError,
    openapi::MAX_BODY_BYTES,
    parameters::{NamespaceUserRatePath, QueuePath, TenantUserRatePath},
    router::{finish, positive_integer},
    views,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Request, State},
    http::request::Parts,
    response::{IntoResponse, Response},
};
use std::{sync::Arc, time::Duration};
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserRateOperation {
    InspectUserRate,
    SetUserRate,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRateTarget {
    pub key: UserRateKey,
    pub operation: UserRateOperation,
}
/// Verify credentials and explicitly grant this exact shared key and operation.
/// Participating partition or global grants never imply permission here.
pub trait UserRateAuthorizer: Send + Sync {
    fn authorize_user_rate<'a>(
        &'a self,
        bearer: &'a str,
        target: &'a UserRateTarget,
    ) -> AuthorizationFuture<'a>;
}
#[derive(Clone)]
pub(crate) struct UserRateState {
    authorizer: Arc<dyn UserRateAuthorizer>,
    inspection: Arc<dyn UserRateInspectionRepository>,
    updates: Option<Arc<dyn UserRateRepository>>,
}
pub fn user_rate_inspection_router(
    authorizer: Arc<dyn UserRateAuthorizer>,
    inspection: Arc<dyn UserRateInspectionRepository>,
) -> Router {
    finish(
        routes(false),
        UserRateState {
            authorizer,
            inspection,
            updates: None,
        },
    )
}
pub fn user_rate_management_router(
    authorizer: Arc<dyn UserRateAuthorizer>,
    inspection: Arc<dyn UserRateInspectionRepository>,
    updates: Arc<dyn UserRateRepository>,
) -> Router {
    finish(
        routes(true).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        UserRateState {
            authorizer,
            inspection,
            updates: Some(updates),
        },
    )
}
pub(crate) fn routes(updates: bool) -> OpenApiRouter<UserRateState> {
    use UserRateOperation::*;
    use UserRateScope::*;
    let router = OpenApiRouter::new()
        .routes(routes!(inspect_namespace).layer(Extension((NamespaceGlobal, InspectUserRate))))
        .routes(routes!(inspect_tenant).layer(Extension((TenantGlobal, InspectUserRate))))
        .routes(routes!(inspect_provider).layer(Extension((ProviderOnly, InspectUserRate))));
    if updates {
        router
            .routes(routes!(set_namespace).layer(Extension((NamespaceGlobal, SetUserRate))))
            .routes(routes!(set_tenant).layer(Extension((TenantGlobal, SetUserRate))))
            .routes(routes!(set_provider).layer(Extension((ProviderOnly, SetUserRate))))
    } else {
        router
    }
}
struct AuthorizedUserRate {
    target: UserRateTarget,
    actor: ActorId,
}
impl FromRequestParts<UserRateState> for AuthorizedUserRate {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &UserRateState,
    ) -> Result<Self, Response> {
        async {
            let (scope, operation) = *parts
                .extensions
                .get::<(UserRateScope, UserRateOperation)>()
                .ok_or_else(ApiError::inconsistent)?;
            crate::parameters::validate_encoding(parts.uri.path())?;
            let key = match scope {
                UserRateScope::NamespaceGlobal => {
                    let Path(p) = Path::<NamespaceUserRatePath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    UserRateKey::Namespace {
                        namespace: NamespaceId::new(p.namespace)
                            .map_err(|_| ApiError::invalid())?,
                        user: EffectiveUserId::new(p.effective_user)
                            .map_err(|_| ApiError::invalid())?,
                    }
                }
                UserRateScope::TenantGlobal => {
                    let Path(p) = Path::<TenantUserRatePath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    UserRateKey::Tenant {
                        namespace: NamespaceId::new(p.namespace)
                            .map_err(|_| ApiError::invalid())?,
                        tenant: TenantId::new(p.tenant).map_err(|_| ApiError::invalid())?,
                        user: EffectiveUserId::new(p.effective_user)
                            .map_err(|_| ApiError::invalid())?,
                    }
                }
                UserRateScope::ProviderOnly => {
                    let Path(p) = Path::<QueuePath>::from_request_parts(parts, state)
                        .await
                        .map_err(|_| ApiError::invalid())?;
                    UserRateKey::Provider {
                        partition: PartitionKey::new(
                            NamespaceId::new(p.namespace).map_err(|_| ApiError::invalid())?,
                            TenantId::new(p.tenant).map_err(|_| ApiError::invalid())?,
                            ProviderId::new(p.provider).map_err(|_| ApiError::invalid())?,
                        ),
                        user: EffectiveUserId::new(p.effective_user)
                            .map_err(|_| ApiError::invalid())?,
                    }
                }
            };
            let target = UserRateTarget { key, operation };
            let actor = state
                .authorizer
                .authorize_user_rate(bearer_credential(&parts.headers)?, &target)
                .await?;
            if parts.uri.query().is_some_and(|query| !query.is_empty()) {
                return Err(ApiError::invalid());
            }
            Ok::<_, ApiError>(Self { target, actor })
        }
        .await
        .map_err(IntoResponse::into_response)
    }
}
fn policy(p: UserRateSnapshot) -> Result<dto::RatePolicy, ApiError> {
    if p.version == 0
        || p.version > i64::MAX as u64
        || p.last_authorized_start_at
            .is_some_and(|last| p.next_slot_at.is_none_or(|next| next < last))
    {
        return Err(ApiError::inconsistent());
    }
    Ok(dto::RatePolicy {
        start_interval_us: views::interval(p.rate.start_interval())?,
        version: p.version.to_string(),
        last_authorized_start_at: views::optional_time(p.last_authorized_start_at)?,
        next_slot_at: views::optional_time(p.next_slot_at)?,
    })
}
async fn inspect(
    auth: AuthorizedUserRate,
    state: UserRateState,
) -> Result<Json<dto::RatePolicy>, ApiError> {
    let p = state
        .inspection
        .user_rate(&auth.target.key)
        .await?
        .ok_or_else(ApiError::missing)?;
    Ok(Json(policy(p)?))
}
async fn set(
    auth: AuthorizedUserRate,
    state: UserRateState,
    request: Request,
) -> Result<Json<dto::RateOutcome>, ApiError> {
    let b: dto::UserRateRequest = body(request, &state).await?;
    let command = UserRateCommand {
        key: auth.target.key,
        actor: auth.actor,
        reason: ErrorCode::new(b.reason).map_err(|_| ApiError::invalid())?,
        rate: UserRateLimit::new(Duration::from_micros(positive_integer(
            &b.start_interval_us,
        )?))
        .map_err(|_| ApiError::invalid())?,
    };
    let result = state
        .updates
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .set_user_rate(&command)
        .await
        .map_err(|e| match e {
            UserRateError::InvalidInterval => ApiError::invalid(),
            UserRateError::VersionExhausted => ApiError::conflict(ApiErrorCode::VersionExhausted),
            UserRateError::InconsistentState => ApiError::inconsistent(),
            UserRateError::Unavailable => ApiError::unavailable(),
        })?;
    let (changed, p) = match result {
        UserRateOutcome::Changed(p) => (true, p),
        UserRateOutcome::AlreadyInRequestedState(p) => (false, p),
        UserRateOutcome::NotFound => return Err(ApiError::missing()),
    };
    Ok(Json(dto::RateOutcome {
        outcome: dto::ChangeState::from_changed(changed),
        policy: policy(p)?,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/user-rates/namespaces/{namespace}/users/{effective_user}",
    operation_id = "inspectNamespaceUserRate",
    tag = "User rate limits",
    summary = "Inspect exact namespace user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Read-only stored policy; grants no execution authority.",
    params(NamespaceUserRatePath),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RatePolicy),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse)
    )
)]
async fn inspect_namespace(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
) -> Result<Json<dto::RatePolicy>, ApiError> {
    inspect(auth, state).await
}

#[utoipa::path(
    put,
    path = "/v1/user-rates/namespaces/{namespace}/users/{effective_user}",
    operation_id = "setNamespaceUserRate",
    tag = "User rate limits",
    summary = "Set exact namespace user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Authorization precedes body validation. Audits authenticated actor and current before values; matching state is a no-op. Old claims must decline and redispatch after a policy change.",
    params(NamespaceUserRatePath),
    request_body(
        content = dto::UserRateRequest,
        description = "Closed JSON, maximum 4096 bytes.",
        example = json!(dto::UserRateRequest { start_interval_us: "1000".into(), reason: "maintenance".into() })
    ),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RateOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Policy version exhausted.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse)
    )
)]
async fn set_namespace(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
    request: Request,
) -> Result<Json<dto::RateOutcome>, ApiError> {
    set(auth, state, request).await
}

#[utoipa::path(
    get,
    path = "/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/users/{effective_user}",
    operation_id = "inspectTenantUserRate",
    tag = "User rate limits",
    summary = "Inspect exact tenant user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Read-only stored policy; grants no execution authority.",
    params(TenantUserRatePath),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RatePolicy),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse)
    )
)]
async fn inspect_tenant(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
) -> Result<Json<dto::RatePolicy>, ApiError> {
    inspect(auth, state).await
}

#[utoipa::path(
    put,
    path = "/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/users/{effective_user}",
    operation_id = "setTenantUserRate",
    tag = "User rate limits",
    summary = "Set exact tenant user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Authorization precedes body validation. Audits authenticated actor and current before values; matching state is a no-op. Old claims must decline and redispatch after a policy change.",
    params(TenantUserRatePath),
    request_body(
        content = dto::UserRateRequest,
        description = "Closed JSON, maximum 4096 bytes.",
        example = json!(dto::UserRateRequest { start_interval_us: "1000".into(), reason: "maintenance".into() })
    ),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RateOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Policy version exhausted.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse)
    )
)]
async fn set_tenant(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
    request: Request,
) -> Result<Json<dto::RateOutcome>, ApiError> {
    set(auth, state, request).await
}

#[utoipa::path(
    get,
    path = "/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/providers/{provider}/users/{effective_user}",
    operation_id = "inspectProviderUserRate",
    tag = "User rate limits",
    summary = "Inspect exact provider user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Read-only stored policy; grants no execution authority.",
    params(QueuePath),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RatePolicy),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse)
    )
)]
async fn inspect_provider(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
) -> Result<Json<dto::RatePolicy>, ApiError> {
    inspect(auth, state).await
}

#[utoipa::path(
    put,
    path = "/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/providers/{provider}/users/{effective_user}",
    operation_id = "setProviderUserRate",
    tag = "User rate limits",
    summary = "Set exact provider user rate",
    description = "Independent shared-target permission required. Partition and global grants imply no access. Authorization precedes body validation. Audits authenticated actor and current before values; matching state is a no-op. Old claims must decline and redispatch after a policy change.",
    params(QueuePath),
    request_body(
        content = dto::UserRateRequest,
        description = "Closed JSON, maximum 4096 bytes.",
        example = json!(dto::UserRateRequest { start_interval_us: "1000".into(), reason: "maintenance".into() })
    ),
    responses(
        (status = 200, description = "Current policy or desired-state receipt.", body = dto::RateOutcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact shared operation/key denied.", body = dto::ErrorResponse),
        (status = 404, description = "Missing exact shared rate row; never provisioned.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored or adapter state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Policy version exhausted.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "JSON content type required.", body = dto::ErrorResponse)
    )
)]
async fn set_provider(
    auth: AuthorizedUserRate,
    State(state): State<UserRateState>,
    request: Request,
) -> Result<Json<dto::RateOutcome>, ApiError> {
    set(auth, state, request).await
}
