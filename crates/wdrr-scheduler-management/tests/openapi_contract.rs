use axum::{Router, body::Body, http::Request};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;

struct Deny;
impl ManagementAuthorizer for Deny {
    fn authorize<'a>(&'a self, _: &'a str, _: &'a ManagementTarget) -> AuthorizationFuture<'a> {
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
        pause: r.clone(),
        drain: r.clone(),
        hold: r.clone(),
        weight: r.clone(),
        provider_rate: r.clone(),
        provider_concurrency: r.clone(),
        unstarted_capacity: r.clone(),
    }
}
fn router(profile: ManagementApiProfile) -> Router {
    use ManagementApiProfile::*;
    let r = Arc::new(NeverCalled);
    let auth = Arc::new(Deny);
    match profile {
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
    ];
    let jobs = ["inspectJob", "inspectJobDeliveries"];
    for (profile, with_controls, with_jobs, with_wake) in [
        (PartitionInspection, false, false, false),
        (PartitionManagement, true, false, false),
        (PartitionInspectionWithJobs, false, true, false),
        (PartitionManagementWithJobs, true, true, false),
        (PartitionManagementWithJobControls, true, true, true),
    ] {
        let spec = serde_json::to_value(openapi_for(profile)).unwrap();
        let operations = operations(&spec);
        let mut expected: BTreeSet<_> = reads.into_iter().map(str::to_owned).collect();
        if with_controls {
            expected.extend(controls.into_iter().map(str::to_owned));
        }
        if with_jobs {
            expected.extend(jobs.into_iter().map(str::to_owned));
        }
        if with_wake {
            expected.insert("wakeRetry".into());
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
            for parameter in op["parameters"].as_array().unwrap() {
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
