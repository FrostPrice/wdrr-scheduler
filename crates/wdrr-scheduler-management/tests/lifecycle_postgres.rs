mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
const JOB: &str = "/v1/partitions/sample/tenant/provider/queues/user/jobs/sample-job";
async fn send(
    app: &Router,
    path: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    body: String,
) -> (u16, Value) {
    let mut request = Request::builder().method("POST").uri(path);
    if let Some(t) = token {
        request = request.header("authorization", format!("Bearer {t}"));
    }
    if let Some(t) = content_type {
        request = request.header("content-type", t);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status().as_u16();
    if status == 401 {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let bytes = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
async fn post(app: &Router, action: &str) -> (u16, Value) {
    send(
        app,
        &format!("{JOB}/{action}"),
        Some("synthetic-operator"),
        Some("application/json"),
        json!({"reason":"operator-request"}).to_string(),
    )
    .await
}
async fn state(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j)) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q)) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p)) FROM scheduler_partitions p),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'audits',(SELECT count(*) FROM scheduler_audit),'outbox',(SELECT count(*) FROM scheduler_outbox))::text").fetch_one(&f.pool).await.unwrap()
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_is_atomic_idempotent_and_audits_authenticated_actor()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup_lifecycle().await?;
    let (a, b) = tokio::join!(post(&app, "cancel"), post(&app, "cancel"));
    assert_eq!((a.0, b.0), (200, 200));
    assert_eq!(a.1["delivery_id"], b.1["delivery_id"]);
    assert_eq!(a.1["transition_version"], "1");
    let mut outcomes = vec![
        a.1["outcome"].as_str().unwrap().to_owned(),
        b.1["outcome"].as_str().unwrap().to_owned(),
    ];
    outcomes.sort();
    assert_eq!(outcomes, ["already_cancelled", "cancelled"]);
    let counts:(i64,i64,i64,Option<i64>,i64,i64)=sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_capacity),p.pending_count,q.pending_count,q.head_sequence,(SELECT count(*) FROM scheduler_audit),(SELECT count(*) FROM scheduler_outbox) FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q").fetch_one(&f.pool).await?;
    assert_eq!(counts, (0, 0, 0, None, 1, 1));
    let audit: (String, String, String) =
        sqlx::query_as("SELECT actor,reason,job_id FROM scheduler_audit")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(
        audit,
        (
            "authenticated-operator".into(),
            "operator-request".into(),
            "sample-job".into()
        )
    );
    let (s, v) = post(&app, "expire").await;
    assert_eq!(s, 409);
    assert_eq!(v["error"]["code"], "already_terminal");
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expiry_enforces_deadline_and_repeats_without_a_second_transition()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup_lifecycle().await?;
    let before = state(&f).await;
    let (s, v) = post(&app, "expire").await;
    assert_eq!(s, 409);
    assert_eq!(v["error"]["code"], "not_due");
    assert_eq!(state(&f).await, before);
    sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'")
        .execute(&f.pool)
        .await?;
    let (a, b) = tokio::join!(post(&app, "expire"), post(&app, "expire"));
    assert_eq!((a.0, b.0), (200, 200));
    assert_eq!(a.1["delivery_id"], b.1["delivery_id"]);
    assert_eq!(a.1["transition_version"], "1");
    let mut outcomes = vec![
        a.1["outcome"].as_str().unwrap().to_owned(),
        b.1["outcome"].as_str().unwrap().to_owned(),
    ];
    outcomes.sort();
    assert_eq!(outcomes, ["already_expired", "expired"]);
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT pending_count,(SELECT count(*) FROM scheduler_outbox),(SELECT count(*) FROM scheduler_audit WHERE actor='authenticated-operator' AND reason='operator-request') FROM scheduler_capacity").fetch_one(&f.pool).await?;
    assert_eq!(counts, (0, 1, 1));
    Ok(())
}
async fn lease(f: &support::PostgresFixture, started: bool) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='token',claimed_at=clock_timestamp()-interval '2 minutes',lease_expires_at=clock_timestamp()-interval '1 minute',handoff_expires_at=clock_timestamp()-interval '90 seconds',attempt_started_at=CASE WHEN $1 THEN clock_timestamp()-interval '2 minutes' ELSE NULL END,previous_attempts=CASE WHEN $1 THEN 1 ELSE 0 END").bind(started).execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET in_flight=1,unstarted=$1")
        .bind(i32::from(!started))
        .execute(&f.pool)
        .await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn leased_expiry_is_refused_and_cancellation_preserves_started_reservations()
-> Result<(), Box<dyn std::error::Error>> {
    for started in [false, true] {
        let (f, app) = support::setup_lifecycle().await?;
        lease(&f, started).await?;
        sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'")
            .execute(&f.pool)
            .await?;
        let before = state(&f).await;
        let (s, v) = post(&app, "expire").await;
        assert_eq!(s, 409);
        assert_eq!(v["error"]["code"], "leased");
        assert_eq!(state(&f).await, before);
        let (s, v) = post(&app, "cancel").await;
        assert_eq!(s, 200);
        if started {
            assert_eq!(
                v,
                json!({"outcome":"requested","delivery_id":null,"transition_version":null})
            );
            assert_eq!(post(&app, "cancel").await.1["outcome"], "already_requested");
        } else {
            assert_eq!(v["outcome"], "cancelled");
        }
        let counts:(i64,i32,i32,i64)=sqlx::query_as("SELECT pending_count,in_flight,unstarted,(SELECT count(*) FROM scheduler_outbox) FROM scheduler_partitions").fetch_one(&f.pool).await?;
        assert_eq!(counts, if started { (1, 1, 0, 0) } else { (0, 0, 0, 1) });
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exact_scope_permissions_and_closed_bodies_precede_mutation()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, app) = support::setup_lifecycle().await?;
    let before = state(&f).await;
    for action in ["cancel", "expire"] {
        let path = format!("{JOB}/{action}");
        for (token, status) in [
            (None, 401),
            (Some("bad"), 401),
            (Some("synthetic-reader"), 403),
        ] {
            assert_eq!(
                send(&app, &path, token, None, "x".repeat(5000)).await.0,
                status
            );
        }
        for wrong in [
            path.replace("/provider/", "/other/"),
            path.replace("/user/", "/other/"),
            path.replace("/sample-job/", "/missing/"),
        ] {
            assert_eq!(
                send(
                    &app,
                    &wrong,
                    Some("synthetic-operator"),
                    Some("application/json"),
                    json!({"reason":"test"}).to_string()
                )
                .await
                .0,
                404
            );
        }
        for body in [
            json!({}),
            json!({"reason":""}),
            json!({"reason":"\u{0}"}),
            json!({"reason":1}),
            json!({"reason":"test","actor":"spoof"}),
            json!({"reason":"test","job_id":"other"}),
            json!({"reason":"test","expected_transition_version":"1"}),
        ] {
            assert_eq!(
                send(
                    &app,
                    &path,
                    Some("synthetic-operator"),
                    Some("application/json"),
                    body.to_string()
                )
                .await
                .0,
                400
            );
        }
        for (ct, b, s) in [
            (None, "{}".into(), 415),
            (Some("application/json"), "{".into(), 400),
            (Some("application/json"), "x".repeat(5000), 413),
            (
                Some("application/json"),
                "{\"reason\":\"a\",\"reason\":\"b\"}".into(),
                400,
            ),
        ] {
            assert_eq!(
                send(&app, &path, Some("synthetic-operator"), ct, b).await.0,
                s
            );
        }
        assert_eq!(
            send(
                &app,
                &format!("{path}?actor=spoof"),
                Some("synthetic-operator"),
                Some("application/json"),
                json!({"reason":"test"}).to_string()
            )
            .await
            .0,
            400
        );
    }
    assert_eq!(state(&f).await, before);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_event_and_audit_errors_rollback_all_state()
-> Result<(), Box<dyn std::error::Error>> {
    for action in ["cancel", "expire"] {
        let (f, app) = support::setup_lifecycle().await?;
        sqlx::query("UPDATE scheduler_jobs SET expires_at=clock_timestamp()-interval '1 second'")
            .execute(&f.pool)
            .await?;
        sqlx::query("CREATE FUNCTION reject_lifecycle() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic rejection'; END $$").execute(&f.pool).await?;
        for table in ["scheduler_audit", "scheduler_outbox"] {
            sqlx::query(&format!("CREATE TRIGGER reject_lifecycle BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION reject_lifecycle()")).execute(&f.pool).await?;
            let before = state(&f).await;
            assert_eq!(post(&app, action).await.0, 503);
            assert_eq!(state(&f).await, before);
            sqlx::query(&format!("DROP TRIGGER reject_lifecycle ON {table}"))
                .execute(&f.pool)
                .await?;
        }
        let controls = support::lifecycle_controls(&f.pool);
        let scope = scope();
        let actor = ActorId::new("operator")?;
        let reason = ErrorCode::new("test")?;
        let before = state(&f).await;
        if action == "cancel" {
            assert_eq!(
                controls
                    .cancellation
                    .cancel_scoped(
                        &ScopedCancellationCommand {
                            scope,
                            actor,
                            reason
                        },
                        &controls.cancellation_event,
                        OutboxLimits::new(1)?
                    )
                    .await,
                Err(CancellationError::BodyTooLarge)
            );
        } else {
            assert_eq!(
                controls
                    .expiry
                    .expire_job_scoped(
                        &ScopedJobExpiryCommand {
                            scope,
                            actor,
                            reason
                        },
                        &controls.expiry_event,
                        OutboxLimits::new(1)?
                    )
                    .await,
                Err(ExpiryError::BodyTooLarge)
            );
        }
        assert_eq!(state(&f).await, before);
    }
    Ok(())
}
fn scope() -> JobInspectionScope {
    JobInspectionScope {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        job_id: JobId::new("sample-job").unwrap(),
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scope_changes_and_disappearance_during_capacity_lock_wait_are_not_found()
-> Result<(), Box<dyn std::error::Error>> {
    for action in ["cancel", "expire"] {
        for remove in [false, true] {
            let (f, app) = support::setup_lifecycle().await?;
            sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight) VALUES ('sample','tenant','provider','other',1)").execute(&f.pool).await?;
            let mut tx = f.pool.begin().await?;
            sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
                .fetch_one(&mut *tx)
                .await?;
            let action = action.to_owned();
            let task = tokio::spawn(async move { post(&app, &action).await });
            tokio::time::timeout(std::time::Duration::from_secs(5),async {loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT pending_count FROM scheduler_capacity%')").fetch_one(&f.pool).await?;
            if waiting {break Ok::<(),sqlx::Error>(());}tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }}).await??;
            if remove {
                sqlx::query("DELETE FROM scheduler_jobs")
                    .execute(&mut *tx)
                    .await?;
            } else {
                sqlx::query(
                    "UPDATE scheduler_jobs SET effective_user='other',transition_version=7",
                )
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            let before = state(&f).await;
            let (s, v) = task.await?;
            assert_eq!(s, 404);
            assert_eq!(v, json!({"error":{"code":"not_found"}}));
            assert_eq!(state(&f).await, before);
        }
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn legacy_router_does_not_enable_lifecycle_routes() -> Result<(), Box<dyn std::error::Error>>
{
    let (_, app) = support::setup().await?;
    for action in ["cancel", "expire"] {
        assert_eq!(post(&app, action).await.0, 404);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn wrong_scope_does_not_wait_for_owner_writer_locks() -> Result<(), Box<dyn std::error::Error>>
{
    let (f, app) = support::setup_lifecycle().await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
        .fetch_one(&mut *tx)
        .await?;
    for action in ["cancel", "expire"] {
        for wrong in [
            JOB.replace("/user/", "/other/"),
            JOB.replace("/provider/", "/other/"),
            JOB.replace("/sample/", "/other/"),
            JOB.replace("/tenant/", "/other/"),
        ] {
            // The fixture policy denies foreign namespace/tenant before storage;
            // wrong user/provider are authorized targets but absent in PostgreSQL.
            let expected = if wrong.contains("/other/tenant/") || wrong.contains("/sample/other/") {
                403
            } else {
                404
            };
            let (s, v) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                send(
                    &app,
                    &format!("{wrong}/{action}"),
                    Some("synthetic-operator"),
                    Some("application/json"),
                    json!({"reason":"test"}).to_string(),
                ),
            )
            .await?;
            assert_eq!(s, expected);
            assert!(v["error"].get("details").is_none());
        }
    }
    tx.rollback().await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn version_exhaustion_and_unavailable_storage_are_sanitized()
-> Result<(), Box<dyn std::error::Error>> {
    for action in ["cancel", "expire"] {
        let (f, app) = support::setup_lifecycle().await?;
        sqlx::query("UPDATE scheduler_jobs SET transition_version=9223372036854775807,expires_at=clock_timestamp()-interval '1 second'").execute(&f.pool).await?;
        let before = state(&f).await;
        assert_eq!(
            post(&app, action).await,
            (500, json!({"error":{"code":"inconsistent_state"}}))
        );
        assert_eq!(state(&f).await, before);
        f.pool.close().await;
        assert_eq!(
            post(&app, action).await,
            (503, json!({"error":{"code":"unavailable"}}))
        );
    }
    Ok(())
}
