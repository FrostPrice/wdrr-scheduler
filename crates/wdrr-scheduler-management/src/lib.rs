//! Application-authorized HTTP management boundary for partition operations.
//! Applications supply credential verification, access policy, and hosting.
mod auth;
mod capacity;
mod controls;
mod display_alias;
mod dto;
mod eligibility;
mod error;
mod jobs;
mod metrics;
mod openapi;
mod outbox;
mod parameters;
mod reconciliation;
mod router;
mod user_rate;
mod views;

pub use controls::{
    JobManagementRepositories, ManagementControls, partition_management_router,
    partition_management_router_with_job_controls, partition_management_router_with_job_lifecycle,
    partition_management_router_with_jobs,
};
pub use jobs::JobLifecycleControls;
pub use openapi::{ManagementApiProfile, openapi, openapi_for};
pub use outbox::{OutboxAuthorizer, OutboxInspection, OutboxOperation, outbox_inspection_router};
pub use reconciliation::{
    ManagementReconciliation, ReconciliationRepairs, partition_reconciliation_router,
    partition_reconciliation_router_with_repairs,
};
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

pub use capacity::{
    CapacityAuthorizer, CapacityOperation, capacity_reconciliation_router,
    capacity_reconciliation_router_with_repairs,
};

pub use eligibility::partition_eligibility_router;

pub use metrics::{
    MetricsAuthorizer, MetricsInspection, MetricsPartition, MetricsSettings, MetricsSettingsError,
    RecoveryBatchMetrics, RecoveryMetrics, RecoveryMetricsSnapshot, operational_metrics_router,
};

pub use user_rate::{
    UserRateAuthorizer, UserRateOperation, UserRateTarget, user_rate_inspection_router,
    user_rate_management_router,
};
