use crate::{
    ManagementOperation as Op,
    controls::body,
    dto,
    error::ApiError,
    parameters::{PartitionPath, QueuePath},
    router::{ApiState, AuthorizedPartition},
};
use axum::{
    Extension, Json,
    extract::{Request, State},
};
use serde::Deserialize;
use utoipa::ToSchema;
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};
use wdrr_scheduler_core::{
    DisplayAlias, DisplayAliasCommand, DisplayAliasUpdate, ErrorCode, PolicyControlError,
};

pub(crate) fn routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(provider_alias).layer(Extension(Op::SetProviderDisplayAlias)))
        .routes(routes!(user_alias).layer(Extension(Op::SetUserDisplayAlias)))
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct DisplayAliasRequest {
    /// Exact display text of 1 to 255 UTF-8 bytes, or null to clear the alias.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schema(required = true, min_length = 1, max_length = 255)]
    display_alias: Option<String>,
    #[schema(min_length = 1, max_length = 255)]
    reason: String,
}

#[utoipa::path(
    put,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/display-alias",
    operation_id = "setProviderDisplayAlias",
    tag = "Partitions",
    summary = "Set or clear a provider display alias",
    params(PartitionPath),
    request_body(
        content = DisplayAliasRequest,
        example = json!({"display_alias":"Email delivery", "reason":"update display name"})
    ),
    responses(
        (status = 200, description = "Desired alias stored or already present.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact target or operation denied.", body = dto::ErrorResponse),
        (status = 404, description = "Provider partition missing.", body = dto::ErrorResponse),
        (status = 413, description = "Request body exceeds the limit.", body = dto::ErrorResponse),
        (status = 415, description = "Expected JSON.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse)
    )
)]
async fn provider_alias(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    apply(auth, state, request).await
}

#[utoipa::path(
    put,
    path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/display-alias",
    operation_id = "setUserDisplayAlias",
    tag = "Queues",
    summary = "Set or clear a user queue display alias",
    params(QueuePath),
    request_body(
        content = DisplayAliasRequest,
        example = json!({"display_alias":"Billing imports", "reason":"update display name"})
    ),
    responses(
        (status = 200, description = "Desired alias stored or already present.", body = dto::Outcome),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Exact target or operation denied.", body = dto::ErrorResponse),
        (status = 404, description = "User queue missing.", body = dto::ErrorResponse),
        (status = 413, description = "Request body exceeds the limit.", body = dto::ErrorResponse),
        (status = 415, description = "Expected JSON.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or storage unavailable.", body = dto::ErrorResponse)
    )
)]
async fn user_alias(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    apply(auth, state, request).await
}

async fn apply(
    auth: AuthorizedPartition,
    state: ApiState,
    request: Request,
) -> Result<Json<dto::Outcome>, ApiError> {
    let input: DisplayAliasRequest = body(request, &state).await?;
    let alias = input
        .display_alias
        .map(DisplayAlias::new)
        .transpose()
        .map_err(|_| ApiError::invalid())?;
    let reason = ErrorCode::new(input.reason).map_err(|_| ApiError::invalid())?;
    let command = DisplayAliasCommand {
        partition: auth.target.partition,
        user: auth.target.effective_user,
        actor: auth.actor,
        reason,
    };
    let ports = state.controls.as_ref().ok_or_else(ApiError::inconsistent)?;
    let result = ports
        .display_alias
        .set_display_alias(&command, alias.as_ref())
        .await
        .map_err(|e| match e {
            PolicyControlError::InconsistentState => ApiError::inconsistent(),
            PolicyControlError::Unavailable => ApiError::unavailable(),
        })?;
    let outcome = match result {
        DisplayAliasUpdate::Missing => return Err(ApiError::missing()),
        DisplayAliasUpdate::Updated => dto::ChangeState::Changed,
        DisplayAliasUpdate::Unchanged => dto::ChangeState::AlreadyInRequestedState,
    };
    Ok(Json(dto::Outcome { outcome }))
}
