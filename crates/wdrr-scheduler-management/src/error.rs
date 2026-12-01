use crate::AuthorizationError;
use crate::dto::{ApiErrorCode as Code, ErrorDetails, ErrorObject, ErrorResponse};
use axum::{
    Json,
    http::{StatusCode, header::WWW_AUTHENTICATE},
    response::{IntoResponse, Response},
};
use wdrr_scheduler_core::InspectionError;

pub(crate) struct ApiError {
    status: StatusCode,
    code: Code,
    details: Option<ErrorDetails>,
}
impl ApiError {
    pub(crate) fn new(status: StatusCode, code: Code) -> Self {
        Self {
            status,
            code,
            details: None,
        }
    }
    pub(crate) fn conflict(code: Code) -> Self {
        Self::new(StatusCode::CONFLICT, code)
    }
    pub(crate) fn details(mut self, details: ErrorDetails) -> Self {
        self.details = Some(details);
        self
    }
    pub(crate) fn invalid() -> Self {
        Self::new(StatusCode::BAD_REQUEST, Code::InvalidRequest)
    }
    pub(crate) fn missing() -> Self {
        Self::new(StatusCode::NOT_FOUND, Code::NotFound)
    }
    pub(crate) fn inconsistent() -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, Code::InconsistentState)
    }
    pub(crate) fn unavailable() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let error = ErrorObject {
            code: self.code,
            details: self.details,
        };
        let mut response = (self.status, Json(ErrorResponse { error })).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                WWW_AUTHENTICATE,
                crate::openapi::BEARER_CHALLENGE.parse().unwrap(),
            );
        }
        response
    }
}
impl From<AuthorizationError> for ApiError {
    fn from(error: AuthorizationError) -> Self {
        match error {
            AuthorizationError::Unauthenticated => {
                Self::new(StatusCode::UNAUTHORIZED, Code::Unauthenticated)
            }
            AuthorizationError::Forbidden => Self::new(StatusCode::FORBIDDEN, Code::Forbidden),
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
