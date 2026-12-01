mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::Value;
use tower::ServiceExt;
const ROOT: &str = "/v1/partitions/sample/tenant/provider/queues/user/jobs/sample-job";
async fn get(router: &Router, path: &str, token: Option<&str>) -> (u16, Value) {
    let mut req = Request::builder().uri(path);
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    let response = router
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let bytes = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scoped_job_http_hides_cross_scope_existence_and_leaves_state_unchanged()
-> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    let (s, v) = get(&router, ROOT, Some("synthetic-reader")).await;
    assert_eq!(s, 200);
    assert_eq!(v["id"], "sample-job");
    assert_eq!(v["transition_version"], "0");
    assert_eq!(v["lease"], Value::Null);
    assert_eq!(v["is_queue_head"], true);
    for path in [
        ROOT.replace("/queues/user/", "/queues/other/"),
        ROOT.replace("/provider/", "/other/"),
        ROOT.replace("sample-job", "missing-job"),
    ] {
        for suffix in ["", "/deliveries"] {
            let (s, v) = get(
                &router,
                &format!("{path}{suffix}"),
                Some("synthetic-reader"),
            )
            .await;
            assert_eq!(s, 404);
            assert_eq!(v, serde_json::json!({"error":{"code":"not_found"}}));
        }
    }
    assert_eq!(
        get(
            &router,
            &ROOT.replace("/queues/user/", "/queues/forbidden/"),
            Some("synthetic-reader")
        )
        .await
        .0,
        403
    );
    for suffix in ["", "/deliveries"] {
        assert_eq!(get(&router, &format!("{ROOT}{suffix}"), None).await.0, 401);
    }
    let (s, v) = get(
        &router,
        &format!("{ROOT}/deliveries"),
        Some("synthetic-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(
        v,
        serde_json::json!({"deliveries":[],"next_after_transition_version":null})
    );
    let counts:(i64,i64,i64,i64)=sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity),(SELECT pending_count FROM scheduler_partitions),(SELECT count(*) FROM scheduler_audit),(SELECT count(*) FROM scheduler_outbox)").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (1, 1, 0, 0));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn delivery_http_reports_claim_states_and_exact_page_continuation()
-> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    for (version, generation, seconds, published) in [
        (1_i64, 0_i64, None, false),
        (3, 1, Some(3600_i64), false),
        (5, 1, Some(-3600), false),
        (7, 1, Some(3600), true),
        (9, i64::MAX, Some(-3600), false),
    ] {
        sqlx::query("INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body,claim_generation,claim_expires_at,published_at) VALUES ($1,'sample-job',$2,'job.updated',65535,$3,$4,clock_timestamp()+$5::bigint*interval '1 second',CASE WHEN $6 THEN clock_timestamp() ELSE NULL END)").bind(format!("delivery-{version}")).bind(version).bind(b"synthetic-event-body".to_vec()).bind(generation).bind(seconds).bind(published).execute(&fixture.pool).await?;
    }
    let (s, v) = get(
        &router,
        &format!("{ROOT}/deliveries?limit=3"),
        Some("synthetic-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(v["next_after_transition_version"], "5");
    let rows = v["deliveries"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|d| d["publication_state"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["pending", "claimed", "claim_expired"]
    );
    assert!(
        rows.iter()
            .all(|d| d["observed_at"] == rows[0]["observed_at"])
    );
    assert_eq!(rows[0]["body_size"], "20");
    assert_eq!(rows[0]["payload_version"], 65535);
    let (s, v) = get(
        &router,
        &format!("{ROOT}/deliveries?limit=2&after_transition_version=5"),
        Some("synthetic-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(v["next_after_transition_version"], Value::Null);
    assert_eq!(v["deliveries"][0]["publication_state"], "published");
    assert_eq!(
        v["deliveries"][1]["publication_state"],
        "generation_exhausted"
    );
    for forbidden in [
        "synthetic-event-body",
        "claim_generation",
        "lease_token",
        "payload_bytes",
        "application_reference",
    ] {
        assert!(!v.to_string().contains(forbidden));
    }
    for q in [
        "limit=101",
        "after_transition_version=0",
        "after_transition_version=01",
        "effective_user=other",
        "limit=1&limit=2",
    ] {
        assert_eq!(
            get(
                &router,
                &format!("{ROOT}/deliveries?{q}"),
                Some("synthetic-reader")
            )
            .await
            .0,
            400
        );
    }
    fixture.pool.close().await;
    for suffix in ["", "/deliveries"] {
        let (s, v) = get(
            &router,
            &format!("{ROOT}{suffix}"),
            Some("synthetic-reader"),
        )
        .await;
        assert_eq!(s, 503);
        assert_eq!(v, serde_json::json!({"error":{"code":"unavailable"}}));
    }
    Ok(())
}
