use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
#[derive(Default)]
struct Policy {
    operations: Mutex<Vec<OutboxOperation>>,
}
impl OutboxAuthorizer for Policy {
    fn authorize_outbox<'a>(
        &'a self,
        bearer: &'a str,
        operation: OutboxOperation,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            self.operations.lock().unwrap().push(operation);
            match bearer {
                "global" => (),
                "pages" if operation == OutboxOperation::ListUnpublished => (),
                "health" if operation == OutboxOperation::InspectHealth => (),
                "partition-reader" | "pages" | "health" => {
                    return Err(AuthorizationError::Forbidden);
                }
                "auth-offline" => return Err(AuthorizationError::Unavailable),
                _ => return Err(AuthorizationError::Unauthenticated),
            }
            Ok(ActorId::new("global-reader").unwrap())
        })
    }
}
struct Repo {
    pages: Mutex<Vec<OutboxBacklogPage>>,
    limits: Mutex<Vec<u16>>,
    rows: Vec<DeliverySummary>,
    health: OutboxBacklogHealth,
    error: Option<InspectionError>,
}
fn delivery(id: &str) -> DeliverySummary {
    DeliverySummary {
        id: DeliveryId::new(id).unwrap(),
        job_id: JobId::new("job").unwrap(),
        transition_version: TransitionVersion::new(i64::MAX as u64).unwrap(),
        event_type: EventType::new("job.updated").unwrap(),
        payload_version: std::num::NonZeroU16::new(1).unwrap(),
        body_size: i64::MAX as u64,
        created_at: UNIX_EPOCH - Duration::from_micros(1),
        published_at: None,
        claim_expires_at: None,
        observed_at: UNIX_EPOCH,
        publication_state: DeliveryPublicationState::Pending,
    }
}
impl Default for Repo {
    fn default() -> Self {
        Self {
            pages: Mutex::new(vec![]),
            limits: Mutex::new(vec![]),
            rows: vec![],
            health: OutboxBacklogHealth {
                observed_at: UNIX_EPOCH,
                sampled_count: 0,
                complete: true,
                oldest_created_at: None,
                ready_to_claim: 0,
                not_yet_eligible: 0,
                claimed: 0,
                generation_exhausted: 0,
            },
            error: None,
        }
    }
}
impl OutboxBacklogInspectionRepository for Repo {
    fn unpublished_deliveries<'a>(
        &'a self,
        page: &'a OutboxBacklogPage,
    ) -> InspectionFuture<'a, Vec<DeliverySummary>> {
        Box::pin(async move {
            self.pages.lock().unwrap().push(page.clone());
            self.error.map_or_else(|| Ok(self.rows.clone()), Err)
        })
    }
}
impl OutboxHealthInspectionRepository for Repo {
    fn backlog_health<'a>(
        &'a self,
        limit: OutboxHealthLimit,
    ) -> InspectionFuture<'a, OutboxBacklogHealth> {
        Box::pin(async move {
            self.limits.lock().unwrap().push(limit.get());
            self.error.map_or_else(|| Ok(self.health.clone()), Err)
        })
    }
}
fn app(repo: Arc<Repo>, policy: Arc<Policy>) -> Router {
    outbox_inspection_router(policy, repo)
}
async fn get(app: &Router, path: &str, headers: &[&str]) -> (u16, Value) {
    let mut request = Request::builder().uri(path);
    for header in headers {
        request = request.header("authorization", *header);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status().as_u16();
    if status == 401 {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let body = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
async fn read(app: &Router, path: &str) -> (u16, Value) {
    get(app, path, &["Bearer global"]).await
}
#[tokio::test]
async fn separate_global_permissions_precede_query_parsing_and_storage() {
    let repo = Arc::new(Repo::default());
    let policy = Arc::new(Policy::default());
    let app = app(repo.clone(), policy.clone());
    for path in [
        "/v1/outbox/unpublished?limit=bad",
        "/v1/outbox/health?limit=bad",
    ] {
        for (header, status) in [
            (None, 401),
            (Some("Basic token"), 401),
            (Some("Bearer bad"), 401),
            (Some("Bearer partition-reader"), 403),
            (Some("Bearer auth-offline"), 503),
        ] {
            assert_eq!(
                get(&app, path, &header.into_iter().collect::<Vec<_>>())
                    .await
                    .0,
                status
            );
        }
        assert_eq!(
            get(&app, path, &["Bearer global", "Bearer other"]).await.0,
            401
        );
    }
    assert!(repo.pages.lock().unwrap().is_empty());
    assert!(repo.limits.lock().unwrap().is_empty());
    assert_eq!(
        get(&app, "/v1/outbox/unpublished?limit=bad", &["Bearer health"])
            .await
            .0,
        403
    );
    assert_eq!(
        get(&app, "/v1/outbox/health?limit=bad", &["Bearer pages"])
            .await
            .0,
        403
    );
    assert_eq!(
        get(&app, "/v1/outbox/unpublished", &["Bearer pages"])
            .await
            .0,
        200
    );
    assert_eq!(
        get(&app, "/v1/outbox/health", &["Bearer health"]).await.0,
        200
    );
    let ops = policy.operations.lock().unwrap();
    assert!(ops.contains(&OutboxOperation::InspectHealth));
    assert!(ops.contains(&OutboxOperation::ListUnpublished));
}
#[tokio::test]
async fn queries_are_closed_bounded_and_cursor_pairs_are_lossless() {
    let repo = Arc::new(Repo::default());
    let app = app(repo.clone(), Arc::new(Policy::default()));
    for query in [
        "limit=0",
        "limit=101",
        "limit=65536",
        "limit=bad",
        "limit=1&limit=2",
        "unknown=1",
        "after_delivery_id=id",
        "after_created_at=1969-12-31T23%3A59%3A59.999999Z",
        "after_created_at=bad&after_delivery_id=id",
        "after_created_at=2026-01-01T00%3A00%3A00.1234560001Z&after_delivery_id=id",
        "after_created_at=2026-01-01T00%3A00%3A00.12345600000001%2B01%3A00&after_delivery_id=id",
        "after_created_at=1970-01-01T00%3A00%3A00.000000001Z&after_delivery_id=id",
        "after_created_at=2016-12-31T23%3A59%3A60Z&after_delivery_id=id",
        "after_created_at=1970-01-01T00%3A00%3A00Z&after_delivery_id=",
        "after_created_at=1970-01-01T00%3A00%3A00Z&after_delivery_id=%ff",
        "after_created_at=1970-01-01T00%3A00%3A00Z&after_delivery_id=%G1",
        "after_created_at=1970-01-01T00%3A00%3A00Z&after_delivery_id=a&after_delivery_id=b",
    ] {
        assert_eq!(
            read(&app, &format!("/v1/outbox/unpublished?{query}"))
                .await
                .0,
            400,
            "{query}"
        );
    }
    for query in [
        "limit=0",
        "limit=1001",
        "limit=bad",
        "limit=1&limit=2",
        "after_delivery_id=id",
    ] {
        assert_eq!(
            read(&app, &format!("/v1/outbox/health?{query}")).await.0,
            400
        );
    }
    assert!(repo.pages.lock().unwrap().is_empty());
    assert!(repo.limits.lock().unwrap().is_empty());
    assert_eq!(read(&app,"/v1/outbox/unpublished?limit=100&after_created_at=1970-01-01T00%3A59%3A59.999999%2B01%3A00&after_delivery_id=id").await.0,200);
    {
        let pages = repo.pages.lock().unwrap();
        assert_eq!(pages[0].limit(), 100);
        assert_eq!(
            pages[0].after.as_ref().unwrap().created_at,
            UNIX_EPOCH - Duration::from_micros(1)
        );
    }
    assert_eq!(read(&app,"/v1/outbox/unpublished?after_created_at=1970-01-01T00%3A00%3A00.1234560000Z&after_delivery_id=id").await.0,200);
    assert_eq!(
        repo.pages.lock().unwrap()[1]
            .after
            .as_ref()
            .unwrap()
            .created_at,
        UNIX_EPOCH + Duration::from_micros(123456)
    );
    assert_eq!(read(&app, "/v1/outbox/health?limit=1000").await.0, 200);
    assert_eq!(repo.limits.lock().unwrap().as_slice(), [1000]);
    let path = "/v1/outbox/unpublished?after_created_at=1970-01-01T00%3A00%3A00Z&after_delivery_id=%EF%BF%BD%25";
    assert_eq!(read(&app, path).await.0, 200);
    assert_eq!(
        repo.pages.lock().unwrap()[2]
            .after
            .as_ref()
            .unwrap()
            .delivery_id
            .as_str(),
        "\u{fffd}%"
    );
}
#[tokio::test]
async fn full_pages_hint_continuation_short_and_empty_pages_do_not() {
    for (rows, limit, next) in [
        (vec![delivery("a"), delivery("b")], 2, true),
        (vec![delivery("a")], 2, false),
        (vec![], 2, false),
    ] {
        let app = app(
            Arc::new(Repo {
                rows,
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
        );
        let (s, v) = read(&app, &format!("/v1/outbox/unpublished?limit={limit}")).await;
        assert_eq!(s, 200);
        if next {
            assert_eq!(
                v["next_after"],
                json!({"created_at":"1969-12-31T23:59:59.999999Z","delivery_id":"b"})
            );
            assert_eq!(v["deliveries"][0]["body_size"], i64::MAX.to_string());
            assert_eq!(
                v["deliveries"][0]["transition_version"],
                i64::MAX.to_string()
            );
        } else {
            assert_eq!(v["next_after"], Value::Null);
        }
        let text = v.to_string();
        for forbidden in [
            "claim_generation",
            "lease_token",
            "payload_bytes",
            "synthetic-secret",
        ] {
            assert!(!text.contains(forbidden));
        }
    }
}
#[tokio::test]
async fn health_reports_only_the_bounded_sample_with_explicit_completeness() {
    for complete in [true, false] {
        let health = OutboxBacklogHealth {
            sampled_count: 4,
            complete,
            oldest_created_at: Some(UNIX_EPOCH - Duration::from_micros(1)),
            ready_to_claim: 1,
            not_yet_eligible: 1,
            claimed: 1,
            generation_exhausted: 1,
            ..Repo::default().health
        };
        let app = app(
            Arc::new(Repo {
                health,
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
        );
        let (s, v) = read(&app, "/v1/outbox/health?limit=4").await;
        assert_eq!(s, 200);
        assert_eq!(v["complete"], complete);
        assert_eq!(v["sample_limit"], 4);
        assert_eq!(v["sampled_count"], 4);
        assert_eq!(v["not_yet_eligible"], 1);
        assert_eq!(v["oldest_created_at"], "1969-12-31T23:59:59.999999Z");
    }
    let repo = Arc::new(Repo::default());
    let app = app(repo.clone(), Arc::new(Policy::default()));
    assert_eq!(
        read(&app, "/v1/outbox/health").await.1,
        json!({"sample_limit":100,"observed_at":"1970-01-01T00:00:00Z","sampled_count":0,"complete":true,"oldest_created_at":null,"ready_to_claim":0,"not_yet_eligible":0,"claimed":0,"generation_exhausted":0})
    );
    assert_eq!(read(&app, "/v1/outbox/unpublished").await.0, 200);
    assert_eq!(repo.pages.lock().unwrap()[0].limit(), 50);
}
#[tokio::test]
async fn backlog_rejects_the_input_cursor_anywhere_in_a_timestamp_tie() {
    let app = app(
        Arc::new(Repo {
            rows: vec![delivery("b"), delivery("a")],
            ..Repo::default()
        }),
        Arc::new(Policy::default()),
    );
    let path = "/v1/outbox/unpublished?limit=2&after_created_at=1969-12-31T23%3A59%3A59.999999Z&after_delivery_id=";
    assert_eq!(
        read(&app, &format!("{path}a")).await,
        (500, json!({"error":{"code":"inconsistent_state"}}))
    );
    // Equal timestamp IDs are ordered by the repository collation.
    assert_eq!(read(&app, &format!("{path}c")).await.0, 200);
}
#[tokio::test]
async fn adapter_errors_and_inconsistent_ordering_are_sanitized() {
    for (error, status, code) in [
        (InspectionError::InvalidCursor, 400, "invalid_request"),
        (
            InspectionError::InconsistentState,
            500,
            "inconsistent_state",
        ),
        (InspectionError::Unavailable, 503, "unavailable"),
    ] {
        let app = app(
            Arc::new(Repo {
                error: Some(error),
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
        );
        for path in ["/v1/outbox/unpublished", "/v1/outbox/health"] {
            assert_eq!(
                read(&app, path).await,
                (status, json!({"error":{"code":code}}))
            );
        }
    }
    let mut published = delivery("a");
    published.published_at = Some(UNIX_EPOCH);
    let mut earlier = delivery("a");
    earlier.created_at -= Duration::from_micros(1);
    for (limit, rows) in [
        (2, vec![delivery("b"), earlier]),
        (2, vec![delivery("a"), delivery("a")]),
        (1, vec![published]),
        (1, vec![delivery("a"), delivery("b")]),
    ] {
        let app = app(
            Arc::new(Repo {
                rows,
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
        );
        let path = format!("/v1/outbox/unpublished?limit={limit}");
        assert_eq!(read(&app, &path).await.0, 500);
    }
    let mut health = Repo::default().health;
    health.complete = false;
    let app = app(
        Arc::new(Repo {
            health,
            ..Repo::default()
        }),
        Arc::new(Policy::default()),
    );
    assert_eq!(read(&app, "/v1/outbox/health").await.0, 500);
}
#[tokio::test]
async fn standalone_router_has_only_diagnostic_routes_and_safe_fallbacks() {
    let app = app(Arc::new(Repo::default()), Arc::new(Policy::default()));
    assert_eq!(
        read(&app, "/v1/partitions/sample/tenant/provider/health")
            .await
            .0,
        404
    );
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/outbox/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 405);
    assert_eq!(response.headers()["cache-control"], "no-store");
}
