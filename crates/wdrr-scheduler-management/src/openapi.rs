//! Documentation is collected from the same registrations as the Axum routers.
use crate::router::ApiState;
use utoipa::openapi::{
    Info, OpenApi, RefOr,
    header::Header,
    schema::{ObjectBuilder, Type},
    security::{Http, HttpAuthScheme, SecurityRequirement, SecurityScheme},
};
use utoipa_axum::router::OpenApiRouter;

pub(crate) const CACHE_CONTROL: &str = "no-store";
pub(crate) const BEARER_CHALLENGE: &str = "Bearer";
pub(crate) const MAX_BODY_BYTES: usize = 4096;

/// Capabilities corresponding exactly to the public router constructors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagementApiProfile {
    PartitionInspection,
    OperationalMetrics,
    UserRateInspection,
    UserRateManagement,
    PartitionEligibility,
    PartitionManagement,
    PartitionInspectionWithJobs,
    PartitionManagementWithJobs,
    PartitionManagementWithJobControls,
    PartitionManagementWithJobLifecycle,
    OutboxInspection,
    CapacityReconciliation,
    CapacityReconciliationWithRepairs,
    PartitionReconciliation,
    PartitionReconciliationWithRepairs,
}

pub(crate) fn registered_routes(profile: ManagementApiProfile) -> OpenApiRouter<ApiState> {
    use ManagementApiProfile::*;
    let mut router = crate::router::read_routes();
    if matches!(
        profile,
        PartitionManagement
            | PartitionManagementWithJobs
            | PartitionManagementWithJobControls
            | PartitionManagementWithJobLifecycle
    ) {
        router = router.merge(crate::controls::write_routes());
    }
    if matches!(
        profile,
        PartitionInspectionWithJobs
            | PartitionManagementWithJobs
            | PartitionManagementWithJobControls
            | PartitionManagementWithJobLifecycle
    ) {
        router = router.merge(crate::jobs::read_routes());
    }
    if matches!(
        profile,
        PartitionManagementWithJobControls | PartitionManagementWithJobLifecycle
    ) {
        router = router.merge(crate::jobs::retry_wake::routes());
    }
    if profile == PartitionManagementWithJobLifecycle {
        router = router.merge(crate::jobs::lifecycle::routes());
    }
    router
}
/// Generate the complete contract, including optional job controls and global operations.
pub fn openapi() -> OpenApi {
    let mut api = openapi_for(ManagementApiProfile::PartitionManagementWithJobLifecycle);
    api.merge(openapi_for(ManagementApiProfile::OutboxInspection));
    api.merge(openapi_for(
        ManagementApiProfile::PartitionReconciliationWithRepairs,
    ));
    api.merge(openapi_for(
        ManagementApiProfile::CapacityReconciliationWithRepairs,
    ));
    api.merge(openapi_for(ManagementApiProfile::PartitionEligibility));
    api.merge(openapi_for(ManagementApiProfile::OperationalMetrics));
    api.merge(openapi_for(ManagementApiProfile::UserRateManagement));
    api.info.description = Some("All optional partition/job, scoped reconciliation/repair, global capacity check/repair, global outbox operations, operational metrics, and exact shared user-rate policies. Applications explicitly compose routers and provide separate global and shared-policy authorization; partition permissions do not grant global access. Snapshot observations never authorize execution or publication.".into());
    api
}

/// Generate documentation for the capabilities enabled by a router constructor.
/// Applications may set their own servers or expose this through a docs route.
pub fn openapi_for(profile: ManagementApiProfile) -> OpenApi {
    let mut api = if matches!(
        profile,
        ManagementApiProfile::UserRateInspection | ManagementApiProfile::UserRateManagement
    ) {
        crate::user_rate::routes(profile == ManagementApiProfile::UserRateManagement).into_openapi()
    } else if profile == ManagementApiProfile::OperationalMetrics {
        crate::metrics::routes().into_openapi()
    } else if profile == ManagementApiProfile::PartitionEligibility {
        crate::eligibility::routes().into_openapi()
    } else if matches!(
        profile,
        ManagementApiProfile::CapacityReconciliation
            | ManagementApiProfile::CapacityReconciliationWithRepairs
    ) {
        crate::capacity::routes(profile == ManagementApiProfile::CapacityReconciliationWithRepairs)
            .into_openapi()
    } else if profile == ManagementApiProfile::OutboxInspection {
        crate::outbox::routes().into_openapi()
    } else if matches!(
        profile,
        ManagementApiProfile::PartitionReconciliation
            | ManagementApiProfile::PartitionReconciliationWithRepairs
    ) {
        crate::reconciliation::routes(
            profile == ManagementApiProfile::PartitionReconciliationWithRepairs,
        )
        .into_openapi()
    } else {
        registered_routes(profile).into_openapi()
    };
    api.info = Info::new("WDRR management API", env!("CARGO_PKG_VERSION"));
    api.info.description = Some(format!(
        "Application-authorized partition inspection and audited controls. Body limit is {MAX_BODY_BYTES} bytes. Wide counters, versions, and microsecond intervals are decimal strings. Snapshot observations do not authorize execution. Applications provide credential verification, exact operation/target access policy, TLS, and hosting. This document contains only the selected router profile's operations."
    ));
    if matches!(
        profile,
        ManagementApiProfile::UserRateInspection | ManagementApiProfile::UserRateManagement
    ) {
        api.info.description = Some("Exact provider, tenant or namespace user-rate inspection and explicitly enabled audited setters. Applications supply UserRateAuthorizer with independent inspect/set permissions for the exact typed shared key. Partition/job and global grants imply no access. Existing rows only; no scope conversion or provisioning. Upgrade claim/start readers before enabling updates. A changed policy fences old unstarted claims for decline and redispatch. Conservative committed slots and retained last-start anchors prevent catch-up credit. Bodies are closed JSON limited to 4096 bytes; wide intervals and versions are decimal strings. Policy reads never authorize execution.".into());
    }
    if profile == ManagementApiProfile::OutboxInspection {
        api.info.description = Some("Global cross-partition outbox diagnostics. Applications supply a separate OutboxAuthorizer and explicitly grant each operation for the entire scheduler database. Partition/job credentials do not imply access. Bounded samples and pages never authorize publication or establish publisher idleness.".into());
    }
    if matches!(
        profile,
        ManagementApiProfile::CapacityReconciliation
            | ManagementApiProfile::CapacityReconciliationWithRepairs
    ) {
        api.info.description = Some("Global pending capacity reconciliation and explicitly enabled audited repair. Applications supply a separate CapacityAuthorizer and independently grant each database-wide operation. Partition/job and outbox grants do not imply access. Incomplete samples cannot certify consistency. Repair recounts under the singleton writer lock and may delay admissions and terminal transitions across partitions. Bodies are limited to 4096 bytes; stored and corrected counters are decimal strings.".into());
    }
    if profile == ManagementApiProfile::OperationalMetrics {
        api.info.description=Some("Global Prometheus text 0.0.4 exporter with fixed bounded deployment targets and independent MetricsAuthorizer access. Eligibility/outbox counts remain bounded samples with completeness indicators. Local recovery counters report returned results, not exact durable totals. Database observations have independent timestamps and grant no execution or repair authority.".into());
    }
    api.components
        .get_or_insert_with(Default::default)
        .add_security_scheme(
            "bearerAuth",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
    let security = vec![SecurityRequirement::new("bearerAuth", Vec::<String>::new())];
    api.security = Some(security.clone());
    let cache = Header::new(
        ObjectBuilder::new()
            .schema_type(Type::String)
            .enum_values(Some([CACHE_CONTROL]))
            .build(),
    );
    let challenge = Header::new(
        ObjectBuilder::new()
            .schema_type(Type::String)
            .enum_values(Some([BEARER_CHALLENGE]))
            .build(),
    );
    for path in api.paths.paths.values_mut() {
        for operation in [
            &mut path.get,
            &mut path.put,
            &mut path.post,
            &mut path.delete,
            &mut path.options,
            &mut path.head,
            &mut path.patch,
            &mut path.trace,
        ]
        .into_iter()
        .flatten()
        {
            operation.security = Some(security.clone());
            for (status, response) in &mut operation.responses.responses {
                if let RefOr::T(response) = response {
                    response
                        .headers
                        .insert("Cache-Control".into(), cache.clone().into());
                    if status == "401" {
                        response
                            .headers
                            .insert("WWW-Authenticate".into(), challenge.clone().into());
                    }
                }
            }
        }
    }
    api
}
