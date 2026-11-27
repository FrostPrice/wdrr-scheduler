mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;
use wdrr_scheduler_management::partition_inspection_router_with_jobs;
use wdrr_scheduler_postgres::PostgresInspectionRepository;
const JOB: &str = "/v1/partitions/sample/tenant/provider/queues/user/jobs/sample-job";
async fn send(
    app: &Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: String,
) -> (u16, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json");
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
async fn wake(app: &Router, version: &str) -> (u16, Value) {
    send(
        app,
        "POST",
        &format!("{JOB}/retry-wake"),
        Some("synthetic-operator"),
        json!({"expected_transition_version":version,"reason":"provider-recovered"}).to_string(),
    )
    .await
}
async fn seed_retry(f: &support::PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait',transition_version=1,previous_attempts=1,ready_at=clock_timestamp()+interval '1 hour',expires_at=clock_timestamp()+interval '2 hours'").execute(&f.pool).await?;
    Ok(())
}
async fn audit_count(f: &support::PostgresFixture) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await
        .unwrap()
}
async fn preserved_state(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('job',(SELECT to_jsonb(j)-'ready_at' FROM scheduler_jobs j WHERE job_id='sample-job'),'queue',(SELECT to_jsonb(q) FROM scheduler_user_queues q),'partition',(SELECT to_jsonb(p) FROM scheduler_partitions p),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'rates',(SELECT coalesce(jsonb_agg(to_jsonb(r)),'[]'::jsonb) FROM scheduler_user_rates r),'outbox',(SELECT count(*) FROM scheduler_outbox))::text").fetch_one(&f.pool).await.unwrap()
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn inspect_then_wake_audits_authenticated_actor_once_and_preserves_all_gates()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup().await?;
    seed_retry(&f).await?;
    sqlx::query("UPDATE scheduler_partitions SET mode='paused',provider_next_slot_at=clock_timestamp()+interval '1 hour'").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET held=true,deficit=2,visit_funded=true")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES ('provider','sample','tenant','provider','user',1000,clock_timestamp()+interval '1 hour')").execute(&f.pool).await?;
    let (s, observed) = send(&app, "GET", JOB, Some("synthetic-reader"), String::new()).await;
    assert_eq!(s, 200);
    let version = observed["transition_version"].as_str().unwrap();
    assert_eq!(version, "1");
    let before = preserved_state(&f).await;
    let (a, b) = tokio::join!(wake(&app, version), wake(&app, version));
    assert_eq!(a.0, 200);
    assert_eq!(b.0, 200);
    let outcomes = [a.1, b.1];
    let changed = outcomes.iter().find(|o| o["outcome"] == "woken").unwrap();
    let noop = outcomes
        .iter()
        .find(|o| o["outcome"] == "already_ready")
        .unwrap();
    assert_eq!(changed["previous_ready_at"], observed["ready_at"]);
    assert_eq!(changed["ready_at"], noop["ready_at"]);
    assert_eq!(noop["previous_ready_at"], Value::Null);
    assert_eq!(preserved_state(&f).await, before);
    assert_eq!(audit_count(&f).await, 1);
    let audit:(String,String,String,String,String,i64)=sqlx::query_as("SELECT actor,reason,job_id,effective_user,action,retry_wake_transition_version FROM scheduler_audit").fetch_one(&f.pool).await?;
    assert_eq!(
        audit,
        (
            "authenticated-operator".into(),
            "provider-recovered".into(),
            "sample-job".into(),
            "user".into(),
            "retry-woken".into(),
            1
        )
    );
    let (s, stale) = wake(&app, "2").await;
    assert_eq!(s, 409);
    assert_eq!(
        stale,
        json!({"error":{"code":"stale_transition_version","details":{"current_transition_version":"1"}}})
    );
    assert_eq!(audit_count(&f).await, 1);
    sqlx::query("UPDATE scheduler_jobs SET transition_version=2,ready_at=clock_timestamp()+interval '1 hour'").execute(&f.pool).await?;
    let next = preserved_state(&f).await;
    let (s, v) = wake(&app, "1").await;
    assert_eq!(s, 409);
    assert_eq!(v["error"]["details"]["current_transition_version"], "2");
    assert_eq!(audit_count(&f).await, 1);
    let (s, current) = send(&app, "GET", JOB, Some("synthetic-reader"), String::new()).await;
    assert_eq!(s, 200);
    let (s, v) = wake(&app, current["transition_version"].as_str().unwrap()).await;
    assert_eq!(s, 200);
    assert_eq!(v["outcome"], "woken");
    assert_eq!(preserved_state(&f).await, next);
    assert_eq!(audit_count(&f).await, 2);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn forbidden_wrong_scope_and_actor_spoof_requests_cannot_audit_or_disclose_versions()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup().await?;
    seed_retry(&f).await?;
    let before = preserved_state(&f).await;
    for (token, status) in [
        (None, 401),
        (Some("unknown"), 401),
        (Some("synthetic-reader"), 403),
    ] {
        assert_eq!(
            send(
                &app,
                "POST",
                &format!("{JOB}/retry-wake"),
                token,
                "x".repeat(5000)
            )
            .await
            .0,
            status
        );
    }
    for path in [
        JOB.replace("/queues/user/", "/queues/other/"),
        JOB.replace("/provider/", "/other/"),
        JOB.replace("sample-job", "missing-job"),
    ] {
        let (s, v) = send(
            &app,
            "POST",
            &format!("{path}/retry-wake"),
            Some("synthetic-operator"),
            json!({"expected_transition_version":"999","reason":"test"}).to_string(),
        )
        .await;
        assert_eq!(s, 404);
        assert_eq!(v, json!({"error":{"code":"not_found"}}));
    }
    assert_eq!(
        send(
            &app,
            "POST",
            &format!("{JOB}/retry-wake"),
            Some("synthetic-operator"),
            json!({"expected_transition_version":"1","reason":"test","actor":"spoofed"})
                .to_string()
        )
        .await
        .0,
        400
    );
    for version in ["0", "01", "9223372036854775808"] {
        assert_eq!(wake(&app, version).await.0, 400);
    }
    let inspection = Arc::new(PostgresInspectionRepository::new(f.pool.clone()));
    let readonly = partition_inspection_router_with_jobs(
        Arc::new(support::Policy),
        inspection.clone(),
        inspection,
    );
    assert_eq!(wake(&readonly, "1").await.0, 404);
    assert_eq!(preserved_state(&f).await, before);
    assert_eq!(audit_count(&f).await, 0);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn durable_refusals_and_audit_failure_return_sanitized_errors_without_waking()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup().await?;
    seed_retry(&f).await?;
    for (setup, reset, code) in [
        (
            "UPDATE scheduler_jobs SET state='pending'",
            "UPDATE scheduler_jobs SET state='retry_wait'",
            "not_retry_wait",
        ),
        (
            "UPDATE scheduler_jobs SET cancellation_requested=true",
            "UPDATE scheduler_jobs SET cancellation_requested=false",
            "cancellation_requested",
        ),
        (
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'",
            "UPDATE scheduler_jobs SET expires_at=clock_timestamp()+interval '2 hours'",
            "business_deadline_elapsed",
        ),
        (
            "UPDATE scheduler_user_queues SET head_sequence=NULL,pending_count=0",
            "UPDATE scheduler_user_queues SET head_sequence=1,pending_count=1",
            "not_queue_head",
        ),
    ] {
        sqlx::query(setup).execute(&f.pool).await?;
        let before = preserved_state(&f).await;
        let (s, v) = wake(&app, "1").await;
        assert_eq!(s, 409);
        assert_eq!(v, json!({"error":{"code":code}}));
        assert_eq!(preserved_state(&f).await, before);
        sqlx::query(reset).execute(&f.pool).await?;
    }
    let original: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT ready_at FROM scheduler_jobs")
            .fetch_one(&f.pool)
            .await?;
    sqlx::query("CREATE FUNCTION reject_http_retry_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic private audit failure'; END $$").execute(&f.pool).await?;
    sqlx::query("CREATE TRIGGER reject_http_retry_audit BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION reject_http_retry_audit()").execute(&f.pool).await?;
    let (s, v) = wake(&app, "1").await;
    assert_eq!(s, 503);
    assert_eq!(v, json!({"error":{"code":"unavailable"}}));
    let after: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT ready_at FROM scheduler_jobs")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(after, original);
    assert_eq!(audit_count(&f).await, 0);
    f.pool.close().await;
    let (s, v) = wake(&app, "1").await;
    assert_eq!(s, 503);
    assert_eq!(v, json!({"error":{"code":"unavailable"}}));
    Ok(())
}
