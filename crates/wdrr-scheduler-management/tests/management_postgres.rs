mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use tower::ServiceExt;
const ROOT: &str = "/v1/partitions/sample/tenant/provider";
async fn send(
    router: &Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    body: String,
) -> (u16, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    if let Some(ct) = content_type {
        req = req.header("content-type", ct);
    }
    let response = router
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let bytes = to_bytes(response.into_body(), 100_000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
async fn put(router: &Router, path: &str, body: Value) -> (u16, Value) {
    send(
        router,
        "PUT",
        &format!("{ROOT}{path}"),
        Some("synthetic-operator"),
        Some("application/json"),
        body.to_string(),
    )
    .await
}
async fn audit_count(f: &support::PostgresFixture) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await
        .unwrap()
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn setters_preserve_audit_identity_noops_and_conflicts()
-> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    for (path, body) in [
        ("/pause", json!({"paused":true,"reason":"maintenance"})),
        ("/drain", json!({"draining":true,"reason":"maintenance"})),
        (
            "/queues/user/hold",
            json!({"held":true,"reason":"maintenance"}),
        ),
        (
            "/queues/user/weight",
            json!({"weight":2,"reason":"maintenance"}),
        ),
        (
            "/provider-rate",
            json!({"start_interval_us":"2000","reason":"maintenance"}),
        ),
        (
            "/provider-concurrency",
            json!({"max_in_flight":3,"reason":"maintenance"}),
        ),
        (
            "/unstarted-capacity",
            json!({"max_unstarted":2,"reason":"maintenance"}),
        ),
    ] {
        let before = audit_count(&fixture).await;
        let (status, v) = put(&router, path, body.clone()).await;
        assert_eq!(status, 200, "{path}: {v}");
        assert_eq!(v["outcome"], "changed");
        assert_eq!(audit_count(&fixture).await, before + 1);
        let (status, v) = put(&router, path, body).await;
        assert_eq!(status, 200, "{path}: {v}");
        assert_eq!(v["outcome"], "already_in_requested_state");
        assert_eq!(audit_count(&fixture).await, before + 1);
        if path == "/provider-rate" {
            assert_eq!(v["policy"]["start_interval_us"], "2000");
            assert_eq!(v["policy"]["version"], "2");
        }
        if path == "/unstarted-capacity" || path == "/provider-concurrency" {
            assert_eq!(v["policy"]["version"], "2");
        }
    }
    let actors: Vec<String> = sqlx::query_scalar("SELECT DISTINCT actor FROM scheduler_audit")
        .fetch_all(&fixture.pool)
        .await?;
    assert_eq!(actors, ["authenticated-operator"]);
    let before = audit_count(&fixture).await;
    for (path, body, code) in [
        (
            "/pause",
            json!({"paused":false,"reason":"conflict"}),
            "partition_draining",
        ),
        (
            "/queues/user/weight",
            json!({"weight":5,"reason":"conflict"}),
            "exceeds_maximum_weight",
        ),
        (
            "/unstarted-capacity",
            json!({"max_unstarted":4,"reason":"conflict"}),
            "exceeds_provider_concurrency",
        ),
        (
            "/provider-concurrency",
            json!({"max_in_flight":1,"reason":"conflict"}),
            "below_unstarted_cap",
        ),
    ] {
        let (s, v) = put(&router, path, body).await;
        assert_eq!(s, 409, "{path}: {v}");
        assert_eq!(v["error"]["code"], code);
    }
    assert_eq!(audit_count(&fixture).await, before);
    assert_eq!(
        put(
            &router,
            "/drain",
            json!({"draining":false,"reason":"resume"})
        )
        .await
        .0,
        200
    );
    assert_eq!(
        put(&router, "/pause", json!({"paused":true,"reason":"pause"}))
            .await
            .0,
        200
    );
    let (s, v) = put(
        &router,
        "/drain",
        json!({"draining":false,"reason":"conflict"}),
    )
    .await;
    assert_eq!(s, 409);
    assert_eq!(v["error"]["code"], "partition_paused");
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn rejected_mutations_leave_durable_state_unchanged() -> Result<(), Box<dyn std::error::Error>>
{
    let (fixture, router) = support::setup().await?;
    for (suffix, body) in [
        ("/pause", json!({"paused":true,"reason":"test"})),
        ("/drain", json!({"draining":true,"reason":"test"})),
        ("/queues/user/hold", json!({"held":true,"reason":"test"})),
        ("/queues/user/weight", json!({"weight":2,"reason":"test"})),
        (
            "/provider-rate",
            json!({"start_interval_us":"2","reason":"test"}),
        ),
        (
            "/provider-concurrency",
            json!({"max_in_flight":3,"reason":"test"}),
        ),
        (
            "/unstarted-capacity",
            json!({"max_unstarted":2,"reason":"test"}),
        ),
    ] {
        for (token, status) in [
            (None, 401),
            (Some("unknown"), 401),
            (Some("synthetic-reader"), 403),
        ] {
            let (s, _) = send(
                &router,
                "PUT",
                &format!("{ROOT}{suffix}"),
                token,
                Some("application/json"),
                body.to_string(),
            )
            .await;
            assert_eq!(s, status);
        }
        let mut spoof = body;
        spoof["actor"] = json!("spoofed");
        assert_eq!(put(&router, suffix, spoof).await.0, 400);
    }
    for (suffix, body) in [
        ("/pause", json!({"paused":true,"reason":""})),
        ("/pause", json!({"paused":"true","reason":"test"})),
        ("/queues/user/weight", json!({"weight":0,"reason":"test"})),
        (
            "/provider-concurrency",
            json!({"max_in_flight":2147483648_u64,"reason":"test"}),
        ),
        (
            "/unstarted-capacity",
            json!({"max_unstarted":0,"reason":"test"}),
        ),
        (
            "/provider-rate",
            json!({"start_interval_us":"01","reason":"test"}),
        ),
        (
            "/provider-rate",
            json!({"start_interval_us":1,"reason":"test"}),
        ),
    ] {
        assert_eq!(put(&router, suffix, body).await.0, 400, "{suffix}");
    }
    for (content_type, body, status) in [
        (Some("application/json"), "{broken".to_owned(), 400),
        (None, "{}".to_owned(), 415),
        (Some("text/plain"), "{}".to_owned(), 415),
        (
            Some("application/json"),
            json!({"paused":true,"reason":"x".repeat(5000)}).to_string(),
            413,
        ),
    ] {
        assert_eq!(
            send(
                &router,
                "PUT",
                &format!("{ROOT}/pause"),
                Some("synthetic-operator"),
                content_type,
                body
            )
            .await
            .0,
            status
        );
    }
    // Authorization precedes parsing even an oversized, malformed body.
    assert_eq!(
        send(
            &router,
            "PUT",
            &format!("{ROOT}/pause"),
            Some("synthetic-reader"),
            Some("application/json"),
            "x".repeat(5000)
        )
        .await
        .0,
        403
    );
    assert_eq!(
        put(
            &router,
            "/pause?unknown=true",
            json!({"paused":true,"reason":"test"})
        )
        .await
        .0,
        400
    );
    assert_eq!(
        put(
            &router,
            "/queues/forbidden/hold",
            json!({"held":true,"reason":"test"})
        )
        .await
        .0,
        403
    );
    assert_eq!(audit_count(&fixture).await, 0);
    let mode: String = sqlx::query_scalar("SELECT mode FROM scheduler_partitions")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(mode, "active");
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn real_inspection_and_missing_resources_match_the_wire_contract()
-> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    for path in ["/health", "/queues?limit=1", "/queues/user/dispatch"] {
        let (s, v) = send(
            &router,
            "GET",
            &format!("{ROOT}{path}"),
            Some("synthetic-reader"),
            None,
            String::new(),
        )
        .await;
        assert_eq!(s, 200, "{path}: {v}");
        if path == "/health" {
            assert_eq!(v["partition"]["pending_count"], "1");
        }
        if path == "/queues?limit=1" {
            assert_eq!(v["queues"][0]["head"]["id"], "sample-job");
            assert_eq!(v["next_after_ring_position"], Value::Null);
        }
        if path == "/queues/user/dispatch" {
            assert_eq!(v["queue"]["effective_user"], "user");
            assert_eq!(v["provider_start_interval_us"], "1000");
        }
        let text = v.to_string();
        for secret in ["payload", "lease_token", "coordinator_token"] {
            assert!(!text.contains(secret));
        }
    }
    for (path, body) in [
        ("/pause", json!({"paused":true,"reason":"missing"})),
        ("/drain", json!({"draining":true,"reason":"missing"})),
        ("/queues/user/hold", json!({"held":true,"reason":"missing"})),
        (
            "/queues/user/weight",
            json!({"weight":2,"reason":"missing"}),
        ),
        (
            "/provider-rate",
            json!({"start_interval_us":"2","reason":"missing"}),
        ),
        (
            "/provider-concurrency",
            json!({"max_in_flight":3,"reason":"missing"}),
        ),
        (
            "/unstarted-capacity",
            json!({"max_unstarted":2,"reason":"missing"}),
        ),
    ] {
        let (s, v) = send(
            &router,
            "PUT",
            &format!("/v1/partitions/sample/tenant/missing{path}"),
            Some("synthetic-operator"),
            Some("application/json"),
            body.to_string(),
        )
        .await;
        assert_eq!(s, 404, "{path}: {v}");
    }
    assert_eq!(audit_count(&fixture).await, 0);
    Ok(())
}
