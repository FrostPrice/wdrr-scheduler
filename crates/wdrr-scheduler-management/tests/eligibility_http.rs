use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
struct Policy;
impl ManagementAuthorizer for Policy {
    fn authorize<'a>(
        &'a self,
        token: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            assert_eq!(target.operation, ManagementOperation::InspectEligibility);
            assert!(target.effective_user.is_none());
            assert!(target.job_id.is_none());
            match token {
                "offline" => Err(AuthorizationError::Unavailable),
                "reader" if target.partition.provider.as_str() == "provider" => {
                    Ok(ActorId::new("reader").unwrap())
                }
                _ => Err(AuthorizationError::Forbidden),
            }
        })
    }
}
struct Repo {
    calls: AtomicUsize,
    result: Result<Option<PartitionEligibility>, InspectionError>,
}
impl PartitionEligibilityInspectionRepository for Repo {
    fn partition_eligibility<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionEligibility>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { self.result.clone() })
    }
}
fn report() -> PartitionEligibility {
    PartitionEligibility {
        observed_at: SystemTime::UNIX_EPOCH + Duration::from_secs(60),
        sampled_count: 2,
        complete: true,
        eligible_count: 1,
        oldest_eligible_ready_at: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        blockers: vec![
            EligibilityBlockCount {
                blocker: QueueDispatchBlock::QueueHeld,
                count: 1,
            },
            EligibilityBlockCount {
                blocker: QueueDispatchBlock::UserRate,
                count: 1,
            },
        ],
    }
}
fn app(result: Result<Option<PartitionEligibility>, InspectionError>) -> (Router, Arc<Repo>) {
    let r = Arc::new(Repo {
        calls: AtomicUsize::new(0),
        result,
    });
    (partition_eligibility_router(Arc::new(Policy), r.clone()), r)
}
async fn get(a: &Router, suffix: &str, token: &str) -> (u16, Value) {
    let mut b = Request::builder().uri(format!(
        "/v1/partitions/sample/tenant/provider/eligibility{suffix}"
    ));
    if !token.is_empty() {
        b = b.header("authorization", format!("Bearer {token}"));
    }
    let r = a
        .clone()
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.headers()["cache-control"], "no-store");
    if r.status() == 401 {
        assert_eq!(r.headers()["www-authenticate"], "Bearer");
    }
    let status = r.status().as_u16();
    (
        status,
        serde_json::from_slice(&to_bytes(r.into_body(), 100000).await.unwrap()).unwrap(),
    )
}
#[tokio::test]
async fn permissions_and_closed_query_precede_storage() {
    let (a, r) = app(Ok(Some(report())));
    for (token, status) in [("", 401), ("partition-only", 403), ("offline", 503)] {
        assert_eq!(get(&a, "?limit=bad", token).await.0, status);
    }
    for q in [
        "?limit=0",
        "?limit=1001",
        "?limit=1&limit=2",
        "?actor=spoof",
        "?limit=no",
    ] {
        assert_eq!(get(&a, q, "reader").await.0, 400);
    }
    assert_eq!(r.calls.load(Ordering::SeqCst), 0);
    let wrong = a
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/partitions/sample/tenant/other/eligibility?limit=bad")
                .header("authorization", "Bearer reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong.status(), 403);
    assert_eq!(r.calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn exact_partial_empty_and_age_wire_semantics() {
    let (a, _) = app(Ok(Some(report())));
    let (s, b) = get(&a, "", "reader").await;
    assert_eq!(s, 200);
    assert_eq!(b["sample_limit"], 100);
    assert_eq!(b["oldest_eligible_ready_age_us"], "59000000");
    assert_eq!(b["blockers"].as_array().unwrap().len(), 2);
    let mut r = report();
    r.complete = false;
    let (a, _) = app(Ok(Some(r)));
    let (s, b) = get(&a, "?limit=2", "reader").await;
    assert_eq!(s, 200);
    assert_eq!(b["complete"], false);
    let mut r = report();
    r.sampled_count = 0;
    r.eligible_count = 0;
    r.blockers.clear();
    r.oldest_eligible_ready_at = None;
    let (a, _) = app(Ok(Some(r)));
    let (s, b) = get(&a, "", "reader").await;
    assert_eq!(s, 200);
    assert!(b["oldest_eligible_ready_at"].is_null());
    assert!(b["oldest_eligible_ready_age_us"].is_null());
}
#[tokio::test]
async fn malformed_adapter_samples_and_sanitized_errors() {
    for (result, status) in [
        (Ok(None), 404),
        (Err(InspectionError::Unavailable), 503),
        (Err(InspectionError::InconsistentState), 500),
    ] {
        assert_eq!(get(&app(result).0, "", "reader").await.0, status);
    }
    let original = report();
    let mut variants = Vec::new();
    let mut r = original.clone();
    r.eligible_count = 3;
    variants.push(r);
    let mut r = original.clone();
    r.oldest_eligible_ready_at = None;
    variants.push(r);
    let mut r = original.clone();
    r.oldest_eligible_ready_at = Some(r.observed_at + Duration::from_secs(1));
    variants.push(r);
    let mut r = original.clone();
    r.blockers[0].count = 2;
    variants.push(r);
    let mut r = original.clone();
    r.blockers.push(r.blockers[0].clone());
    variants.push(r);
    let mut r = original;
    r.blockers.clear();
    variants.push(r);
    for r in variants {
        assert_eq!(get(&app(Ok(Some(r))).0, "", "reader").await.0, 500);
    }
    let (a, _) = app(Ok(Some(report())));
    assert_eq!(get(&a, "?limit=1", "reader").await.0, 500);
}
