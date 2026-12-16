#[path = "../../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
pub mod postgres;
pub use postgres::PostgresFixture;
use std::{
    num::NonZeroU16,
    sync::Arc,
    time::{Duration, SystemTime},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
use wdrr_scheduler_postgres::*;

const CONSOLE_OPERATOR: &str = "synthetic-console-operator";

pub struct Policy;
impl ManagementAuthorizer for Policy {
    fn authorize<'a>(
        &'a self,
        bearer: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            if !matches!(
                bearer,
                "synthetic-operator" | "synthetic-reader" | CONSOLE_OPERATOR
            ) {
                return Err(AuthorizationError::Unauthenticated);
            }
            if target.partition.namespace.as_str() != "sample"
                || target.partition.tenant.as_str() != "tenant"
                || target.partition.provider.as_str() == "forbidden"
                || target
                    .effective_user
                    .as_ref()
                    .is_some_and(|u| u.as_str() == "forbidden")
            {
                return Err(AuthorizationError::Forbidden);
            }
            if bearer == "synthetic-reader"
                && !matches!(
                    target.operation,
                    ManagementOperation::InspectHealth
                        | ManagementOperation::InspectEligibility
                        | ManagementOperation::ListActiveQueues
                        | ManagementOperation::InspectQueueDispatch
                        | ManagementOperation::InspectJob
                        | ManagementOperation::InspectJobDeliveries
                        | ManagementOperation::CheckPartitionConsistency
                        | ManagementOperation::CheckQueueConsistency
                )
            {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("authenticated-operator").unwrap())
        })
    }
}
#[allow(dead_code)]
pub async fn setup() -> Result<(PostgresFixture, axum::Router), Box<dyn std::error::Error>> {
    setup_inner(false).await
}
#[allow(dead_code)]
pub async fn setup_lifecycle() -> Result<(PostgresFixture, axum::Router), Box<dyn std::error::Error>>
{
    setup_inner(true).await
}
async fn setup_inner(
    lifecycle: bool,
) -> Result<(PostgresFixture, axum::Router), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (100)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES ('sample','tenant','provider',1,'provider',1000,1,4,4,4,16,100,10,1000,2,1)").execute(&fixture.pool).await?;
    let partition = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("provider")?,
    );
    PostgresAdmissionRepository::new(fixture.pool.clone())
        .admit(&NewJob {
            id: JobId::new("sample-job")?,
            partition,
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new("request")?,
            cost: JobCost::new(1)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![1, 2, 3],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        })
        .await?;
    let pause = Arc::new(PostgresPartitionPauseRepository::new(fixture.pool.clone()));
    let authorizer = Arc::new(Policy);
    let inspection = Arc::new(PostgresInspectionRepository::new(fixture.pool.clone()));
    let controls = ManagementControls {
        display_alias: Arc::new(PostgresDisplayAliasRepository::new(fixture.pool.clone())),
        pause: pause.clone(),
        drain: pause,
        hold: Arc::new(PostgresQueueHoldRepository::new(fixture.pool.clone())),
        weight: Arc::new(PostgresQueueWeightRepository::new(fixture.pool.clone())),
        provider_rate: Arc::new(PostgresProviderRateRepository::new(fixture.pool.clone())),
        provider_concurrency: Arc::new(PostgresProviderConcurrencyRepository::new(
            fixture.pool.clone(),
        )),
        unstarted_capacity: Arc::new(PostgresUnstartedCapacityRepository::new(
            fixture.pool.clone(),
        )),
    };
    let jobs = JobManagementRepositories {
        inspection: Arc::new(PostgresInspectionRepository::new(fixture.pool.clone())),
        retry_wake: Arc::new(PostgresRetryWakeRepository::new(fixture.pool.clone())),
    };
    let router = if lifecycle {
        partition_management_router_with_job_lifecycle(
            authorizer,
            inspection,
            controls,
            jobs,
            lifecycle_controls(&fixture.pool),
        )
    } else {
        partition_management_router_with_job_controls(authorizer, inspection, controls, jobs)
    };
    Ok((fixture, router))
}

#[allow(dead_code)]
pub fn lifecycle_controls(pool: &sqlx::PgPool) -> JobLifecycleControls {
    fn event(name: &str) -> CompletionEvent {
        CompletionEvent {
            event_type: EventType::new(name).unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: b"synthetic-event".to_vec(),
        }
    }
    JobLifecycleControls {
        cancellation: Arc::new(PostgresCancellationRepository::new(pool.clone())),
        expiry: Arc::new(PostgresExpiryRepository::new(pool.clone())),
        cancellation_event: event("job.cancelled"),
        expiry_event: event("job.expired"),
        outbox_limits: OutboxLimits::new(64).unwrap(),
    }
}

/// Synthetic global access is intentionally separate from partition credentials.
#[allow(dead_code)]
pub struct OutboxPolicy;
impl OutboxAuthorizer for OutboxPolicy {
    fn authorize_outbox<'a>(
        &'a self,
        bearer: &'a str,
        operation: OutboxOperation,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            match bearer {
                "synthetic-global-reader" => (),
                "synthetic-outbox-pages" if operation == OutboxOperation::ListUnpublished => (),
                "synthetic-outbox-health" if operation == OutboxOperation::InspectHealth => (),
                "synthetic-reader"
                | "synthetic-operator"
                | "synthetic-outbox-pages"
                | "synthetic-outbox-health" => return Err(AuthorizationError::Forbidden),
                _ => return Err(AuthorizationError::Unauthenticated),
            }
            Ok(ActorId::new("authenticated-global-reader").unwrap())
        })
    }
}
#[allow(dead_code)]
pub fn outbox_router(pool: &sqlx::PgPool) -> axum::Router {
    outbox_inspection_router(
        Arc::new(OutboxPolicy),
        Arc::new(PostgresInspectionRepository::new(pool.clone())),
    )
}

#[allow(dead_code)]
pub fn reconciliation_router(pool: &sqlx::PgPool, repairs: bool) -> axum::Router {
    let inspection = Arc::new(PostgresReconciliationRepository::new(pool.clone()));
    if repairs {
        partition_reconciliation_router_with_repairs(
            Arc::new(Policy),
            inspection,
            ReconciliationRepairs {
                queue: Arc::new(PostgresQueueRepairRepository::new(pool.clone())),
                partition: Arc::new(PostgresCounterRepairRepository::new(pool.clone())),
            },
        )
    } else {
        partition_reconciliation_router(Arc::new(Policy), inspection)
    }
}

#[allow(dead_code)]
pub struct CapacityPolicy;
impl CapacityAuthorizer for CapacityPolicy {
    fn authorize_capacity<'a>(
        &'a self,
        bearer: &'a str,
        operation: CapacityOperation,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            match (bearer, operation) {
                ("synthetic-capacity-reader", CapacityOperation::CheckGlobalCapacity)
                | ("synthetic-capacity-operator", CapacityOperation::RepairGlobalCapacity)
                | (
                    CONSOLE_OPERATOR,
                    CapacityOperation::CheckGlobalCapacity
                    | CapacityOperation::RepairGlobalCapacity,
                ) => (),
                (
                    "synthetic-reader"
                    | "synthetic-operator"
                    | "synthetic-global-reader"
                    | "synthetic-capacity-reader"
                    | "synthetic-capacity-operator",
                    _,
                ) => return Err(AuthorizationError::Forbidden),
                _ => return Err(AuthorizationError::Unauthenticated),
            }
            Ok(ActorId::new("authenticated-capacity-actor").unwrap())
        })
    }
}
#[allow(dead_code)]
pub fn capacity_router(pool: &sqlx::PgPool, repairs: bool) -> axum::Router {
    let inspection = Arc::new(PostgresReconciliationRepository::new(pool.clone()));
    if repairs {
        capacity_reconciliation_router_with_repairs(
            Arc::new(CapacityPolicy),
            inspection,
            Arc::new(PostgresCounterRepairRepository::new(pool.clone())),
        )
    } else {
        capacity_reconciliation_router(Arc::new(CapacityPolicy), inspection)
    }
}

#[allow(dead_code)]
pub fn eligibility_router(pool: &sqlx::PgPool) -> axum::Router {
    partition_eligibility_router(
        Arc::new(Policy),
        Arc::new(PostgresInspectionRepository::new(pool.clone())),
    )
}

#[allow(dead_code)]
pub struct MetricsPolicy;
impl MetricsAuthorizer for MetricsPolicy {
    fn authorize_metrics<'a>(&'a self, bearer: &'a str) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            if bearer == "synthetic-metrics" {
                Ok(ActorId::new("authenticated-metrics-reader").unwrap())
            } else if bearer.starts_with("synthetic-") {
                Err(AuthorizationError::Forbidden)
            } else {
                Err(AuthorizationError::Unauthenticated)
            }
        })
    }
}
#[allow(dead_code)]
pub fn metrics_router(pool: &sqlx::PgPool) -> axum::Router {
    operational_metrics_router(
        Arc::new(MetricsPolicy),
        Arc::new(PostgresInspectionRepository::new(pool.clone())),
        MetricsSettings::new(
            vec![MetricsPartition {
                label: "provider_a".into(),
                partition: PartitionKey::new(
                    NamespaceId::new("sample").unwrap(),
                    TenantId::new("tenant").unwrap(),
                    ProviderId::new("provider").unwrap(),
                ),
            }],
            EligibilityLimit::new(1).unwrap(),
            OutboxHealthLimit::new(1).unwrap(),
        )
        .unwrap(),
        Arc::new(RecoveryMetrics::default()),
    )
}

pub struct UserRatePolicy;
impl UserRateAuthorizer for UserRatePolicy {
    fn authorize_user_rate<'a>(
        &'a self,
        bearer: &'a str,
        target: &'a UserRateTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            match (bearer, target.operation) {
                ("synthetic-user-rate-reader", UserRateOperation::InspectUserRate)
                | ("synthetic-user-rate-operator", UserRateOperation::SetUserRate)
                | (
                    CONSOLE_OPERATOR,
                    UserRateOperation::InspectUserRate | UserRateOperation::SetUserRate,
                ) => {}
                (
                    "synthetic-reader"
                    | "synthetic-operator"
                    | "synthetic-global-reader"
                    | "synthetic-capacity-reader"
                    | "synthetic-capacity-operator"
                    | "synthetic-user-rate-reader"
                    | "synthetic-user-rate-operator",
                    _,
                ) => return Err(AuthorizationError::Forbidden),
                _ => return Err(AuthorizationError::Unauthenticated),
            }
            let allowed = match &target.key {
                UserRateKey::Namespace { namespace, user } => {
                    namespace.as_str() == "sample" && user.as_str() != "forbidden"
                }
                UserRateKey::Tenant {
                    namespace,
                    tenant,
                    user,
                } => {
                    namespace.as_str() == "sample"
                        && tenant.as_str() == "tenant"
                        && user.as_str() != "forbidden"
                }
                UserRateKey::Provider { partition, user } => {
                    partition.namespace.as_str() == "sample"
                        && partition.tenant.as_str() == "tenant"
                        && partition.provider.as_str() == "provider"
                        && user.as_str() != "forbidden"
                }
            };
            if !allowed {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("authenticated-user-rate-actor").unwrap())
        })
    }
}
#[allow(dead_code)]
pub fn user_rate_router(pool: &sqlx::PgPool) -> axum::Router {
    let repository = Arc::new(PostgresUserRateRepository::new(pool.clone()));
    user_rate_management_router(Arc::new(UserRatePolicy), repository.clone(), repository)
}
