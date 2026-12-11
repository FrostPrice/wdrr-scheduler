use axum::{Router, body::Body, http::Request};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;

struct Deny(Option<ManagementOperation>);
impl ManagementAuthorizer for Deny {
    fn authorize<'a>(
        &'a self,
        _: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a> {
        if let Some(expected) = self.0 {
            assert_eq!(target.operation, expected);
            assert_eq!(target.partition.namespace.as_str(), "sample");
            assert_eq!(target.partition.tenant.as_str(), "tenant");
            assert_eq!(target.partition.provider.as_str(), "provider");
            assert_eq!(target.effective_user.as_ref().unwrap().as_str(), "user");
            assert_eq!(target.job_id.as_ref().unwrap().as_str(), "job");
        }
        Box::pin(async { Err(AuthorizationError::Forbidden) })
    }
}
impl OutboxAuthorizer for Deny {
    fn authorize_outbox<'a>(&'a self, _: &'a str, _: OutboxOperation) -> AuthorizationFuture<'a> {
        Box::pin(async { Err(AuthorizationError::Forbidden) })
    }
}
impl CapacityAuthorizer for Deny {
    fn authorize_capacity<'a>(
        &'a self,
        _: &'a str,
        _: CapacityOperation,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async { Err(AuthorizationError::Forbidden) })
    }
}
impl MetricsAuthorizer for Deny {
    fn authorize_metrics<'a>(&'a self, _: &'a str) -> AuthorizationFuture<'a> {
        Box::pin(async { Err(AuthorizationError::Forbidden) })
    }
}
impl UserRateAuthorizer for Deny {
    fn authorize_user_rate<'a>(
        &'a self,
        _: &'a str,
        _: &'a UserRateTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async { Err(AuthorizationError::Forbidden) })
    }
}
struct NeverCalled;
macro_rules! unreachable_port {
    ($port:ident,fn $method:ident<$lt:lifetime>($($params:tt)*)->$ret:ty)=>{
        impl $port for NeverCalled {fn $method<$lt>($($params)*)->$ret {unreachable!("authorization must precede repository access")}}
    }
}
unreachable_port!(PartitionHealthInspectionRepository,fn partition_health<'a>(&'a self,_:&'a PartitionKey)->InspectionFuture<'a,Option<PartitionHealth>>);
unreachable_port!(ActiveQueueInspectionRepository,fn active_queues<'a>(&'a self,_:&'a PartitionKey,_:&'a ActiveQueuePage)->InspectionFuture<'a,Option<ActiveQueueSnapshot>>);
unreachable_port!(QueueDispatchInspectionRepository,fn queue_dispatch<'a>(&'a self,_:&'a PartitionKey,_:&'a EffectiveUserId)->InspectionFuture<'a,Option<QueueDispatchSnapshot>>);
unreachable_port!(PartitionPauseRepository,fn set_paused<'a>(&'a self,_:&'a PartitionPauseCommand)->PolicyControlFuture<'a,PartitionPauseOutcome>);
unreachable_port!(PartitionDrainRepository,fn set_draining<'a>(&'a self,_:&'a PartitionDrainCommand)->PolicyControlFuture<'a,PartitionDrainOutcome>);
unreachable_port!(QueueHoldRepository,fn set_held<'a>(&'a self,_:&'a QueueHoldCommand,_:bool)->QueueHoldFuture<'a>);
unreachable_port!(QueueWeightRepository,fn set_weight<'a>(&'a self,_:&'a QueueWeightCommand)->PolicyControlFuture<'a,QueueWeightOutcome>);
unreachable_port!(ProviderRateRepository,fn set_provider_rate<'a>(&'a self,_:&'a ProviderRateCommand)->ProviderRateFuture<'a>);
unreachable_port!(ProviderConcurrencyRepository,fn set_concurrency<'a>(&'a self,_:&'a ProviderConcurrencyCommand)->ProviderConcurrencyFuture<'a>);
unreachable_port!(UnstartedCapacityRepository,fn set_unstarted_capacity<'a>(&'a self,_:&'a UnstartedCapacityCommand)->UnstartedCapacityFuture<'a>);
unreachable_port!(ScopedRetryWakeRepository,fn wake_scoped_retry<'a>(&'a self,_:&'a ScopedRetryWakeCommand)->RetryWakeFuture<'a>);
unreachable_port!(ScopedCancellationRepository,fn cancel_scoped<'a>(&'a self,_:&'a ScopedCancellationCommand,_:&'a CancellationEvent,_:OutboxLimits)->CancellationFuture<'a>);
unreachable_port!(ScopedJobExpiryRepository,fn expire_job_scoped<'a>(&'a self,_:&'a ScopedJobExpiryCommand,_:&'a ExpiryEvent,_:OutboxLimits)->JobExpiryFuture<'a>);
unreachable_port!(OutboxBacklogInspectionRepository,fn unpublished_deliveries<'a>(&'a self,_:&'a OutboxBacklogPage)->InspectionFuture<'a,Vec<DeliverySummary>>);
unreachable_port!(OutboxHealthInspectionRepository,fn backlog_health<'a>(&'a self,_:OutboxHealthLimit)->InspectionFuture<'a,OutboxBacklogHealth>);
unreachable_port!(ReconciliationRepository,fn check_queue<'a>(&'a self,_:&'a PartitionKey,_:&'a EffectiveUserId,_:ReconciliationLimit)->ReconciliationFuture<'a>);
unreachable_port!(PartitionReconciliationRepository,fn check_partition<'a>(&'a self,_:&'a PartitionKey,_:ReconciliationLimit)->PartitionReconciliationFuture<'a>);
unreachable_port!(QueueRepairRepository,fn repair_queue<'a>(&'a self,_:&'a QueueRepairCommand)->QueueRepairFuture<'a>);
unreachable_port!(PartitionCounterRepairRepository,fn repair_partition_counters<'a>(&'a self,_:&'a PartitionCounterRepairCommand)->CounterRepairFuture<'a,PartitionCounterValues>);
unreachable_port!(DisplayAliasRepository,fn set_display_alias<'a>(&'a self,_:&'a DisplayAliasCommand,_:Option<&'a DisplayAlias>)->PolicyControlFuture<'a,DisplayAliasUpdate>);
unreachable_port!(PartitionEligibilityInspectionRepository,fn partition_eligibility<'a>(&'a self,_:&'a PartitionKey,_:EligibilityLimit)->InspectionFuture<'a,Option<PartitionEligibility>>);
unreachable_port!(GlobalCapacityReconciliationRepository,fn check_global_capacity<'a>(&'a self,_:ReconciliationLimit)->GlobalCapacityReconciliationFuture<'a>);
unreachable_port!(GlobalCapacityRepairRepository,fn repair_global_capacity<'a>(&'a self,_:&'a GlobalCapacityRepairCommand)->CounterRepairFuture<'a,u64>);
unreachable_port!(UserRateInspectionRepository,fn user_rate<'a>(&'a self,_:&'a UserRateKey)->InspectionFuture<'a,Option<UserRateSnapshot>>);
unreachable_port!(UserRateRepository,fn set_user_rate<'a>(&'a self,_:&'a UserRateCommand)->UserRateFuture<'a>);
impl ScopedJobInspectionRepository for NeverCalled {
    fn scoped_job<'a>(
        &'a self,
        _: &'a JobInspectionScope,
    ) -> InspectionFuture<'a, Option<JobSummary>> {
        unreachable!("authorization must precede inspection")
    }
    fn scoped_job_deliveries<'a>(
        &'a self,
        _: &'a JobInspectionScope,
        _: &'a DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Option<JobDeliverySnapshot>> {
        unreachable!("authorization must precede history inspection")
    }
}
fn controls(r: &Arc<NeverCalled>) -> ManagementControls {
    ManagementControls {
        display_alias: r.clone(),
        pause: r.clone(),
        drain: r.clone(),
        hold: r.clone(),
        weight: r.clone(),
        provider_rate: r.clone(),
        provider_concurrency: r.clone(),
        unstarted_capacity: r.clone(),
    }
}
fn event() -> CompletionEvent {
    CompletionEvent {
        event_type: EventType::new("job.updated").unwrap(),
        payload_version: std::num::NonZeroU16::new(1).unwrap(),
        body: vec![],
    }
}
fn router(profile: ManagementApiProfile) -> Router {
    router_with_policy(profile, Arc::new(Deny(None)))
}
fn router_with_policy(
    profile: ManagementApiProfile,
    auth: Arc<dyn ManagementAuthorizer>,
) -> Router {
    use ManagementApiProfile::*;
    let r = Arc::new(NeverCalled);
    match profile {
        UserRateInspection => user_rate_inspection_router(Arc::new(Deny(None)), r),
        UserRateManagement => user_rate_management_router(Arc::new(Deny(None)), r.clone(), r),
        OperationalMetrics => operational_metrics_router(
            Arc::new(Deny(None)),
            r,
            MetricsSettings::new(
                vec![],
                EligibilityLimit::new(100).unwrap(),
                OutboxHealthLimit::new(100).unwrap(),
            )
            .unwrap(),
            Arc::new(RecoveryMetrics::default()),
        ),
        PartitionEligibility => partition_eligibility_router(auth, r),
        CapacityReconciliation => capacity_reconciliation_router(Arc::new(Deny(None)), r),
        CapacityReconciliationWithRepairs => {
            capacity_reconciliation_router_with_repairs(Arc::new(Deny(None)), r.clone(), r)
        }
        PartitionReconciliation => partition_reconciliation_router(auth, r),
        PartitionReconciliationWithRepairs => partition_reconciliation_router_with_repairs(
            auth,
            r.clone(),
            ReconciliationRepairs {
                queue: r.clone(),
                partition: r,
            },
        ),
        OutboxInspection => outbox_inspection_router(Arc::new(Deny(None)), r),
        PartitionManagementWithJobLifecycle => partition_management_router_with_job_lifecycle(
            auth,
            r.clone(),
            controls(&r),
            JobManagementRepositories {
                inspection: r.clone(),
                retry_wake: r.clone(),
            },
            JobLifecycleControls {
                cancellation: r.clone(),
                expiry: r,
                cancellation_event: event(),
                expiry_event: event(),
                outbox_limits: OutboxLimits::new(64).unwrap(),
            },
        ),
        PartitionInspection => partition_inspection_router(auth, r),
        PartitionManagement => partition_management_router(auth, r.clone(), controls(&r)),
        PartitionInspectionWithJobs => partition_inspection_router_with_jobs(auth, r.clone(), r),
        PartitionManagementWithJobs => {
            partition_management_router_with_jobs(auth, r.clone(), controls(&r), r)
        }
        PartitionManagementWithJobControls => partition_management_router_with_job_controls(
            auth,
            r.clone(),
            controls(&r),
            JobManagementRepositories {
                inspection: r.clone(),
                retry_wake: r,
            },
        ),
    }
}
fn operations(spec: &Value) -> BTreeSet<(String, String, String)> {
    spec["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, item)| {
            item.as_object()
                .unwrap()
                .iter()
                .map(move |(method, operation)| {
                    (
                        path.clone(),
                        method.clone(),
                        operation["operationId"].as_str().unwrap().to_owned(),
                    )
                })
        })
        .collect()
}
fn concrete(path: &str) -> String {
    path.replace("{namespace}", "sample")
        .replace("{tenant}", "tenant")
        .replace("{provider}", "provider")
        .replace("{effective_user}", "user")
        .replace("{job_id}", "job")
}
#[tokio::test]
async fn each_public_constructor_matches_its_documented_capabilities_and_denies_before_storage() {
    use ManagementApiProfile::*;
    for (path, permission) in [
        ("cancel", ManagementOperation::CancelJob),
        ("expire", ManagementOperation::ExpireJob),
    ] {
        let app = router_with_policy(
            PartitionManagementWithJobLifecycle,
            Arc::new(Deny(Some(permission))),
        );
        let request = Request::builder()
            .method("POST")
            .uri(format!(
                "/v1/partitions/sample/tenant/provider/queues/user/jobs/job/{path}"
            ))
            .header("authorization", "Bearer synthetic-token")
            .body(Body::from("x".repeat(5000)))
            .unwrap();
        assert_eq!(app.oneshot(request).await.unwrap().status(), 403);
    }
    let all = operations(&serde_json::to_value(openapi()).unwrap());
    let reads = [
        "inspectPartitionHealth",
        "listActiveQueues",
        "inspectQueueDispatch",
    ];
    let controls = [
        "setPartitionPause",
        "setPartitionDrain",
        "setQueueHold",
        "setQueueWeight",
        "setProviderRate",
        "setProviderConcurrency",
        "setUnstartedCapacity",
        "setProviderDisplayAlias",
        "setUserDisplayAlias",
    ];
    let jobs = ["inspectJob", "inspectJobDeliveries"];
    for (profile, with_controls, with_jobs, with_wake) in [
        (OperationalMetrics, false, false, false),
        (UserRateInspection, false, false, false),
        (UserRateManagement, false, false, false),
        (PartitionEligibility, false, false, false),
        (CapacityReconciliation, false, false, false),
        (CapacityReconciliationWithRepairs, false, false, false),
        (OutboxInspection, false, false, false),
        (PartitionReconciliation, false, false, false),
        (PartitionReconciliationWithRepairs, false, false, false),
        (PartitionInspection, false, false, false),
        (PartitionManagement, true, false, false),
        (PartitionInspectionWithJobs, false, true, false),
        (PartitionManagementWithJobs, true, true, false),
        (PartitionManagementWithJobControls, true, true, true),
        (PartitionManagementWithJobLifecycle, true, true, true),
    ] {
        let spec = serde_json::to_value(openapi_for(profile)).unwrap();
        let operations = operations(&spec);
        let mut expected: BTreeSet<_> = reads.into_iter().map(str::to_owned).collect();
        if profile == OutboxInspection {
            expected = ["listUnpublishedDeliveries", "inspectOutboxHealth"]
                .into_iter()
                .map(str::to_owned)
                .collect();
        }
        if matches!(
            profile,
            PartitionReconciliation | PartitionReconciliationWithRepairs
        ) {
            expected = ["checkPartitionConsistency", "checkQueueConsistency"]
                .into_iter()
                .map(str::to_owned)
                .collect();
            if profile == PartitionReconciliationWithRepairs {
                expected.extend(["repairPartitionCounters".into(), "repairQueue".into()]);
            }
        }
        if matches!(
            profile,
            CapacityReconciliation | CapacityReconciliationWithRepairs
        ) {
            expected = ["checkGlobalCapacity"]
                .into_iter()
                .map(str::to_owned)
                .collect();
            if profile == CapacityReconciliationWithRepairs {
                expected.insert("repairGlobalCapacity".into());
            }
        }
        if profile == PartitionEligibility {
            expected = ["inspectPartitionEligibility"]
                .into_iter()
                .map(str::to_owned)
                .collect();
        }
        if profile == OperationalMetrics {
            expected = ["scrapeOperationalMetrics"]
                .into_iter()
                .map(str::to_owned)
                .collect();
        }
        if matches!(profile, UserRateInspection | UserRateManagement) {
            expected = [
                "inspectNamespaceUserRate",
                "inspectTenantUserRate",
                "inspectProviderUserRate",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            if profile == UserRateManagement {
                expected.extend([
                    "setNamespaceUserRate".into(),
                    "setTenantUserRate".into(),
                    "setProviderUserRate".into(),
                ]);
            }
        }
        if with_controls {
            expected.extend(controls.into_iter().map(str::to_owned));
        }
        if with_jobs {
            expected.extend(jobs.into_iter().map(str::to_owned));
        }
        if with_wake {
            expected.insert("wakeRetry".into());
        }
        if profile == PartitionManagementWithJobLifecycle {
            expected.extend(["cancelJob".into(), "expireJob".into()]);
        }
        assert_eq!(
            operations
                .iter()
                .map(|(_, _, id)| id.clone())
                .collect::<BTreeSet<_>>(),
            expected,
            "{profile:?}"
        );
        let router = router(profile);
        for (path, method, id) in &all {
            let request = Request::builder()
                .method(method.to_uppercase().as_str())
                .uri(concrete(path))
                .header("authorization", "Bearer synthetic-token")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.headers()["cache-control"], "no-store");
            if expected.contains(id) {
                assert_eq!(response.status(), 403, "{profile:?}: {method} {path}");
            } else {
                assert!(
                    [404, 405].contains(&response.status().as_u16()),
                    "disabled {method} {path} is reachable for {profile:?}"
                );
            }
        }
    }
}
#[test]
fn generated_contract_preserves_headers_authentication_and_wire_constraints() {
    let spec = serde_json::to_value(openapi()).unwrap();
    assert_eq!(spec["openapi"], "3.1.0");
    assert_eq!(
        spec["components"]["securitySchemes"]["bearerAuth"]["scheme"],
        "bearer"
    );
    for item in spec["paths"].as_object().unwrap().values() {
        for op in item.as_object().unwrap().values() {
            assert_eq!(op["security"], serde_json::json!([{"bearerAuth":[]}]));
            for (status, response) in op["responses"].as_object().unwrap() {
                assert_eq!(
                    response["headers"]["Cache-Control"]["schema"]["enum"],
                    serde_json::json!(["no-store"])
                );
                if status == "401" {
                    assert_eq!(
                        response["headers"]["WWW-Authenticate"]["schema"]["enum"],
                        serde_json::json!(["Bearer"])
                    );
                }
            }
            for parameter in op["parameters"].as_array().into_iter().flatten() {
                if parameter["in"] == "path" {
                    assert_eq!(parameter["required"], true);
                }
            }
        }
    }
    let schemas = &spec["components"]["schemas"];
    assert_eq!(
        schemas["PartitionSummary"]["properties"]["pending_count"]["type"],
        "string"
    );
    assert_eq!(
        schemas["RetryWakeRequest"]["properties"]["expected_transition_version"]["pattern"],
        "^[1-9][0-9]*$"
    );
    assert_eq!(schemas["PauseRequest"]["additionalProperties"], false);
    assert!(
        schemas["Queue"]["required"]
            .as_array()
            .unwrap()
            .contains(&Value::from("head"))
    );
    assert!(
        schemas["Queue"]["properties"]["head"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["type"] == "null")
    );
    let params = &spec["paths"]["/v1/partitions/{namespace}/{tenant}/{provider}/queues"]["get"]["parameters"];
    let limit = params
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == "limit")
        .unwrap();
    assert_eq!(limit["schema"]["maximum"], ActiveQueuePage::MAX_LIMIT);
    assert_eq!(limit["schema"]["default"], 50);
    for (name, field) in [
        ("Job", "lease"),
        ("RetryWakeResult", "previous_ready_at"),
        ("PartitionSummary", "coordinator_fence"),
    ] {
        assert!(
            schemas[name]["required"]
                .as_array()
                .unwrap()
                .contains(&Value::from(field)),
            "{name}.{field} must be present even when null"
        );
    }
    assert!(
        !schemas["ErrorObject"]["required"]
            .as_array()
            .unwrap()
            .contains(&Value::from("details"))
    );
    let dispatch = &schemas["QueueDispatch"]["properties"];
    assert!(dispatch.get("queue").is_some());
}
#[test]
fn full_generation_is_deterministic() {
    assert_eq!(
        serde_json::to_string_pretty(&openapi()).unwrap(),
        serde_json::to_string_pretty(&openapi()).unwrap()
    );
}

#[test]
fn generated_contract_matches_the_committed_snapshot() {
    let generated = serde_json::to_string_pretty(&openapi()).unwrap() + "\n";
    assert_eq!(
        generated, OPENAPI,
        "Regenerate with cargo run -p wdrr-scheduler-management --example export_openapi -- --write"
    );
}
