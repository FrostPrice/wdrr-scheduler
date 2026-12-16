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
    assert_eq!(response.headers()["content-type"], "application/json");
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
        ("/pause", json!([true, "maintenance"])),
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
        (
            Some("application/json"),
            r#"{"paused":true,"paused":false,"reason":"maintenance"}"#.to_owned(),
            400,
        ),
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

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn display_alias_workflow_reads_filters_updates_and_audits_exact_targets()
-> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    sqlx::raw_sql(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, weight,          next_sequence, head_sequence, pending_count, display_alias) VALUES          ('sample','tenant','provider','other',1,2,1,1,'Sample imports'),          ('sample','tenant','provider','empty',1,1,NULL,0,NULL);          INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence,          application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at)          VALUES ('other-job','sample','tenant','provider','other',1,'other-request',1,'inline',1,          ''::bytea,clock_timestamp()+interval '1 hour');          UPDATE scheduler_user_queues SET display_alias='Sample imports' WHERE effective_user='user';          UPDATE scheduler_partitions SET pending_count=2;          UPDATE scheduler_capacity SET pending_count=2;",
    )
    .execute(&fixture.pool)
    .await?;

    let router_ref = &router;
    let get = |path: String| async move {
        let (status, value) = send(
            router_ref,
            "GET",
            &format!("{ROOT}{path}"),
            Some("synthetic-reader"),
            None,
            String::new(),
        )
        .await;
        assert_eq!(status, 200, "{path}: {value}");
        value
    };

    let first = get("/queues?limit=1&user_match=Sample%20imports".into()).await;
    assert_eq!(first["queues"].as_array().unwrap().len(), 1);
    assert_eq!(first["queues"][0]["effective_user"], "user");
    assert_eq!(first["queues"][0]["display_alias"], "Sample imports");
    let cursor = first["next_after_ring_position"].as_str().unwrap();
    let second = get(format!(
        "/queues?limit=1&user_match=Sample%20imports&after_ring_position={cursor}"
    ))
    .await;
    assert_eq!(second["queues"].as_array().unwrap().len(), 1);
    assert_eq!(second["queues"][0]["effective_user"], "other");
    assert_eq!(second["queues"][0]["display_alias"], "Sample imports");
    assert_eq!(second["next_after_ring_position"], Value::Null);
    let empty = get("/queues/empty/dispatch".into()).await;
    assert_eq!(empty["queue"]["head"], Value::Null);
    assert_eq!(empty["queue"]["display_alias"], Value::Null);
    let before = get("/queues/user/dispatch".into()).await;

    let user_alias = "/queues/user/display-alias";
    let rename = json!({"display_alias":"Billing imports","reason":"rename queue"});
    assert_eq!(
        send(
            &router,
            "PUT",
            &format!("{ROOT}{user_alias}"),
            Some("synthetic-reader"),
            None,
            "not JSON".into(),
        )
        .await
        .0,
        403
    );
    for body in [
        json!({"reason":"required alias"}),
        json!({"display_alias":"new","reason":"rename","actor":"spoofed"}),
        json!({"display_alias":"é".repeat(128),"reason":"oversized alias"}),
    ] {
        assert_eq!(put(&router, user_alias, body).await.0, 400);
    }
    assert_eq!(
        put(&router, "/queues/missing/display-alias", rename.clone())
            .await
            .0,
        404
    );
    assert_eq!(audit_count(&fixture).await, 0);

    let provider_alias = json!({"display_alias":"Sample provider","reason":"name partition"});
    assert_eq!(
        put(&router, "/display-alias", provider_alias).await,
        (200, json!({"outcome":"changed"}))
    );
    assert_eq!(
        get("/health".into()).await["partition"]["display_alias"],
        "Sample provider"
    );
    assert_eq!(
        put(&router, user_alias, rename.clone()).await,
        (200, json!({"outcome":"changed"}))
    );
    let mut expected_queue = before["queue"].clone();
    expected_queue["display_alias"] = json!("Billing imports");
    assert_eq!(
        get("/queues/user/dispatch".into()).await["queue"],
        expected_queue
    );
    assert_eq!(
        put(&router, user_alias, rename).await,
        (200, json!({"outcome":"already_in_requested_state"}))
    );

    let clear = json!({"display_alias":null,"reason":"clear queue alias"});
    assert_eq!(
        put(&router, user_alias, clear).await,
        (200, json!({"outcome":"changed"}))
    );
    expected_queue["display_alias"] = Value::Null;
    assert_eq!(
        get("/queues/user/dispatch".into()).await["queue"],
        expected_queue
    );
    let by_id = get("/queues?user_match=user".into()).await;
    assert_eq!(by_id["queues"].as_array().unwrap().len(), 1);
    assert_eq!(by_id["queues"][0]["effective_user"], "user");
    assert_eq!(by_id["queues"][0]["display_alias"], Value::Null);

    let audit: Vec<(String, Option<String>, String, String)> = sqlx::query_as(
        "SELECT action, effective_user, actor, reason FROM scheduler_audit ORDER BY audit_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        audit,
        [
            (
                "provider-display-alias-set".into(),
                None,
                "authenticated-operator".into(),
                "name partition".into()
            ),
            (
                "user-display-alias-set".into(),
                Some("user".into()),
                "authenticated-operator".into(),
                "rename queue".into()
            ),
            (
                "user-display-alias-set".into(),
                Some("user".into()),
                "authenticated-operator".into(),
                "clear queue alias".into()
            ),
        ]
    );
    Ok(())
}
