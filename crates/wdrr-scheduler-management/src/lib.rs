//! Application-authorized HTTP management boundary for partition operations.
//! Applications supply credential verification, access policy, and hosting.
mod auth;

pub use auth::{
    AuthorizationError, AuthorizationFuture, ManagementAuthorizer, ManagementOperation,
    ManagementTarget, authorize_bearer,
};

/// Authoritative wire contract; embedding applications may choose how to serve it.
pub const OPENAPI: &str = include_str!("../openapi.json");
