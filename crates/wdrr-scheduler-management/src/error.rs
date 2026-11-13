use crate::AuthorizationError;
use axum::{
    Json,
    http::{StatusCode, header::WWW_AUTHENTICATE},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use wdrr_scheduler_core::InspectionError;

pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
    details: Option<Value>,
}
impl ApiError {
    pub(crate) fn new(status: StatusCode, code: &'static str) -> Self {
        Self {
            status,
            code,
            details: None,
        }
    }
    pub(crate) fn conflict(code: &'static str) -> Self {
        Self::new(StatusCode::CONFLICT, code)
    }
    pub(crate) fn details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
    pub(crate) fn invalid() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request")
    }
    pub(crate) fn missing() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found")
    }
    pub(crate) fn inconsistent() -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "inconsistent_state")
    }
    pub(crate) fn unavailable() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable")
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut error = json!({"code":self.code});
        if let Some(details) = self.details {
            error["details"] = details;
        }
        let mut response = (self.status, Json(json!({"error":error}))).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, "Bearer".parse().unwrap());
        }
        response
    }
}
impl From<AuthorizationError> for ApiError {
    fn from(error: AuthorizationError) -> Self {
        match error {
            AuthorizationError::Unauthenticated => {
                Self::new(StatusCode::UNAUTHORIZED, "unauthenticated")
            }
            AuthorizationError::Forbidden => Self::new(StatusCode::FORBIDDEN, "forbidden"),
            AuthorizationError::Unavailable => Self::unavailable(),
        }
    }
}
impl From<InspectionError> for ApiError {
    fn from(error: InspectionError) -> Self {
        match error {
            InspectionError::InvalidCursor => Self::invalid(),
            InspectionError::Unavailable => Self::unavailable(),
            InspectionError::InconsistentState => Self::inconsistent(),
        }
    }
}
