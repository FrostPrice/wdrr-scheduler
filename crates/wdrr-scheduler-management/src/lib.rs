//! Application-authorized HTTP management boundary for partition operations.
//! Applications supply credential verification, access policy, and hosting.
mod auth;
mod controls;
pub use controls::{
    JobManagementRepositories, ManagementControls, partition_management_router,
    partition_management_router_with_job_controls, partition_management_router_with_jobs,
};
mod dto;
mod error;
mod job_views;
mod jobs;
mod retry_wake;
mod router;
mod views;
pub use router::{
    ManagementInspection, partition_inspection_router, partition_inspection_router_with_jobs,
};

pub use auth::{
    AuthorizationError, AuthorizationFuture, ManagementAuthorizer, ManagementOperation,
    ManagementTarget, authorize_bearer,
};

/// Authoritative wire contract; embedding applications may choose how to serve it.
pub const OPENAPI: &str = include_str!("../openapi.json");
