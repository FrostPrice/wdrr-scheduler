//! Application-authorized HTTP management boundary for partition operations.
//! Applications supply credential verification, access policy, and hosting.
mod auth;
mod controls;
pub use controls::{
    JobManagementRepositories, ManagementControls, partition_management_router,
    partition_management_router_with_job_controls, partition_management_router_with_job_lifecycle,
    partition_management_router_with_jobs,
};
mod dto;
mod error;
mod job_views;
mod jobs;
mod lifecycle;
pub use lifecycle::JobLifecycleControls;
mod openapi;
mod outbox;
pub use outbox::{OutboxAuthorizer, OutboxInspection, OutboxOperation, outbox_inspection_router};
mod parameters;
pub use openapi::{ManagementApiProfile, openapi, openapi_for};
mod reconciliation;
mod retry_wake;
pub use reconciliation::{
    ManagementReconciliation, ReconciliationRepairs, partition_reconciliation_router,
    partition_reconciliation_router_with_repairs,
};
mod router;
mod views;
pub use router::{
    ManagementInspection, partition_inspection_router, partition_inspection_router_with_jobs,
};

pub use auth::{
    AuthorizationError, AuthorizationFuture, ManagementAuthorizer, ManagementOperation,
    ManagementTarget, authorize_bearer,
};

/// Committed full contract snapshot. See export_openapi for generation.
/// Use openapi_for to document a particular router profile.
pub const OPENAPI: &str = include_str!("../openapi.json");

mod capacity;
pub use capacity::{
    CapacityAuthorizer, CapacityOperation, capacity_reconciliation_router,
    capacity_reconciliation_router_with_repairs,
};

mod eligibility;
pub use eligibility::partition_eligibility_router;

mod metrics;
pub use metrics::{
    MetricsAuthorizer, MetricsInspection, MetricsPartition, MetricsSettings, MetricsSettingsError,
    RecoveryBatchMetrics, RecoveryMetrics, RecoveryMetricsSnapshot, operational_metrics_router,
};

mod user_rate;
pub use user_rate::{
    UserRateAuthorizer, UserRateOperation, UserRateTarget, user_rate_inspection_router,
    user_rate_management_router,
};
