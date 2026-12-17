use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
struct Policy;
impl CapacityAuthorizer for Policy {
    fn authorize_capacity<'a>(
        &'a self,
        token: &'a str,
        op: CapacityOperation,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            if token == "offline" {
                return Err(AuthorizationError::Unavailable);
            }
            if token != "all"
                && !matches!(
                    (token, op),
                    ("check", CapacityOperation::CheckGlobalCapacity)
                        | ("repair", CapacityOperation::RepairGlobalCapacity)
                )
            {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("authenticated-actor").unwrap())
        })
    }
}
struct Repo {
    report: Result<Option<GlobalCapacityReconciliation>, ReconciliationError>,
    result: Result<CounterRepairOutcome<u64>, CounterRepairError>,
}
impl GlobalCapacityReconciliationRepository for Repo {
    fn check_global_capacity(
        &self,
        limit: ReconciliationLimit,
    ) -> GlobalCapacityReconciliationFuture<'_> {
        Box::pin(async move {
            assert!((1..=1000).contains(&limit.get()));
            self.report.clone()
        })
    }
}
impl GlobalCapacityRepairRepository for Repo {
    fn repair_global_capacity<'a>(
        &'a self,
        c: &'a GlobalCapacityRepairCommand,
    ) -> CounterRepairFuture<'a, u64> {
        Box::pin(async move {
            assert_eq!(c.actor.as_str(), "authenticated-actor");
            assert_eq!(c.reason.as_str(), "operator-request");
            assert_eq!(c.limit.get(), 100);
            self.result.clone()
        })
    }
}
fn app(
    report: Result<Option<GlobalCapacityReconciliation>, ReconciliationError>,
    result: Result<CounterRepairOutcome<u64>, CounterRepairError>,
) -> Router {
    let r = Arc::new(Repo { report, result });
    capacity_reconciliation_router_with_repairs(Arc::new(Policy), r.clone(), r)
}
async fn send(app: &Router, method: &str, path: &str, token: &str, body: &str) -> (u16, Value) {
    let mut b = Request::builder()
        .method(method)
        .uri(format!("/v1/capacity{path}"))
        .header("content-type", "application/json");
    if !token.is_empty() {
        b = b.header("authorization", format!("Bearer {token}"));
    }
    let r = app
        .clone()
        .oneshot(b.body(Body::from(body.to_owned())).unwrap())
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
fn report(
    n: u16,
    complete: bool,
) -> Result<Option<GlobalCapacityReconciliation>, ReconciliationError> {
    Ok(Some(GlobalCapacityReconciliation {
        stored_pending: 9007199254740993,
        observed_pending: n,
        complete,
    }))
}
#[tokio::test]
async fn global_permissions_precede_invalid_queries_and_bodies() {
    let a = app(
        Err(ReconciliationError::InconsistentState),
        Err(CounterRepairError::InconsistentState),
    );
    for (token, status) in [("", 401), ("partition", 403), ("offline", 503)] {
        assert_eq!(
            send(&a, "GET", "/reconciliation?limit=bad", token, "")
                .await
                .0,
            status
        );
        assert_eq!(
            send(&a, "POST", "/repair", token, &"x".repeat(5000))
                .await
                .0,
            status
        );
    }
    assert_eq!(
        send(&a, "GET", "/reconciliation?limit=bad", "repair", "")
            .await
            .0,
        403
    );
    assert_eq!(send(&a, "POST", "/repair", "check", "invalid").await.0, 403);
}
#[tokio::test]
async fn bounded_observations_and_closed_inputs() {
    let a = app(report(101, false), Ok(CounterRepairOutcome::AlreadyCorrect));
    let (status, b) = send(&a, "GET", "/reconciliation", "check", "").await;
    assert_eq!(status, 200);
    assert_eq!(b["stored_pending"], "9007199254740993");
    assert_eq!(b["observed_pending"], 101);
    assert_eq!(b["pending_matches"], Value::Null);
    assert_eq!(b["is_consistent"], false);
    for q in ["limit=0", "limit=1001", "limit=1&limit=2", "unknown=1"] {
        assert_eq!(
            send(&a, "GET", &format!("/reconciliation?{q}"), "all", "")
                .await
                .0,
            400
        );
    }
    let path = "/repair?dry_run=true";
    let body = r#"{"limit":100,"reason":"operator-request"}"#;
    assert_eq!(send(&a, "POST", path, "check", body).await.0, 403);
    assert_eq!(send(&a, "POST", path, "repair", body).await.0, 400);
    assert_eq!(
        send(&a, "POST", path, "repair", &"x".repeat(5000)).await.0,
        400
    );
    for b in [
        json!({"limit":100,"reason":"operator-request","actor":"spoof"}),
        json!({"limit":0,"reason":"operator-request"}),
        json!({"limit":100}),
        json!({"limit":100,"reason":""}),
    ] {
        assert_eq!(
            send(&a, "POST", "/repair", "all", &b.to_string()).await.0,
            400
        );
    }
    assert_eq!(
        send(&a, "POST", "/repair", "all", &"x".repeat(5000))
            .await
            .0,
        413
    );
}
#[tokio::test]
async fn repair_outcomes_and_sanitized_errors() {
    for (result, status, outcome) in [
        (
            Ok(CounterRepairOutcome::Repaired {
                previous: 9007199254740993,
                corrected: 2,
            }),
            200,
            "repaired",
        ),
        (
            Ok(CounterRepairOutcome::AlreadyCorrect),
            200,
            "already_correct",
        ),
        (Ok(CounterRepairOutcome::Incomplete), 409, ""),
        (Ok(CounterRepairOutcome::ExceedsLimits), 409, ""),
        (Ok(CounterRepairOutcome::NotFound), 404, ""),
        (Err(CounterRepairError::Unavailable), 503, ""),
        (Err(CounterRepairError::InconsistentState), 500, ""),
    ] {
        let a = app(report(0, true), result);
        let (s, b) = send(
            &a,
            "POST",
            "/repair",
            "repair",
            r#"{"limit":100,"reason":"operator-request"}"#,
        )
        .await;
        assert_eq!(s, status);
        if status == 200 {
            assert_eq!(b["outcome"], outcome);
            if outcome == "repaired" {
                assert_eq!(b["previous"], "9007199254740993");
                assert_eq!(b["corrected"], "2");
            } else {
                assert!(b["previous"].is_null());
                assert!(b["corrected"].is_null());
            }
        }
    }
}
#[tokio::test]
async fn missing_invalid_and_unavailable_reports() {
    for (r, status) in [
        (Ok(None), 404),
        (report(100, false), 500),
        (report(102, false), 500),
        (Err(ReconciliationError::Unavailable), 503),
        (Err(ReconciliationError::InconsistentState), 500),
    ] {
        assert_eq!(
            send(
                &app(r, Ok(CounterRepairOutcome::AlreadyCorrect)),
                "GET",
                "/reconciliation",
                "all",
                ""
            )
            .await
            .0,
            status
        );
    }
}

#[tokio::test]
async fn complete_empty_and_exact_reports_and_json_content_type() {
    for n in [0, 2, 100] {
        let a = app(
            Ok(Some(GlobalCapacityReconciliation {
                stored_pending: u64::from(n),
                observed_pending: n,
                complete: true,
            })),
            Ok(CounterRepairOutcome::AlreadyCorrect),
        );
        let (s, b) = send(&a, "GET", "/reconciliation", "check", "").await;
        assert_eq!(s, 200);
        assert_eq!(b["pending_matches"], true);
        assert_eq!(b["is_consistent"], true);
    }
    let a = app(report(0, true), Ok(CounterRepairOutcome::AlreadyCorrect));
    let response = a
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/capacity/repair")
                .header("authorization", "Bearer repair")
                .body(Body::from(r#"{"limit":100,"reason":"operator-request"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 415);
    assert_eq!(response.headers()["cache-control"], "no-store");
}
