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
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(format!("{ROOT}{path}"))
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
async fn get(app: &Router, path: &str) -> (u16, Value) {
    send(app, "GET", path, "synthetic-reader", None).await
}
async fn repair(app: &Router, path: &str, limit: u16) -> (u16, Value) {
    send(
        app,
        "POST",
        path,
        "synthetic-operator",
        Some(json!({"limit":limit,"reason":"operator-request"})),
    )
    .await
}
async fn snapshot(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q) ORDER BY effective_user) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p) ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(to_jsonb(r)) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(to_jsonb(o)) FROM scheduler_outbox o),'audit',(SELECT count(*) FROM scheduler_audit))::text").fetch_one(&f.pool).await.unwrap()
}
async fn unrelated(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id) FROM scheduler_jobs j),'partition_policy',(SELECT to_jsonb(p)-'pending_count'-'in_flight'-'unstarted' FROM scheduler_partitions p),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(to_jsonb(r)) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(to_jsonb(o)) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await.unwrap()
}
async fn seed_second(f: &support::PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_user_queues SET next_sequence=3")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_jobs SELECT (jsonb_populate_record(NULL::scheduler_jobs,to_jsonb(j)||'{\"job_id\":\"second-job\",\"user_sequence\":2}'::jsonb)).* FROM scheduler_jobs j WHERE job_id='sample-job'").execute(&f.pool).await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn detect_repair_recheck_and_repeat_audit_once_preserving_unrelated_state()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let app = support::reconciliation_router(&f.pool, true);
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2,head_sequence=2,next_sequence=3,deficit=2,visit_funded=true,held=true").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count=3,in_flight=1,unstarted=1,mode='paused',provider_next_slot_at=clock_timestamp()+interval '1 hour'").execute(&f.pool).await?;
    let before = unrelated(&f).await;
    let (s, q) = get(&app, "/queues/user/reconciliation").await;
    assert_eq!(s, 200);
    assert_eq!(q["stored_pending"], "2");
    assert_eq!(q["stored_head_sequence"], "2");
    assert_eq!(q["observed_head_sequence"], "1");
    assert_eq!(q["is_consistent"], false);
    let (_, p) = get(&app, "/reconciliation").await;
    assert_eq!(p["stored_in_flight"], "1");
    assert_eq!(p["observed_in_flight"], 0);
    assert_eq!(p["is_consistent"], false);
    let (a, b) = tokio::join!(
        repair(&app, "/queues/user/repair", 100),
        repair(&app, "/queues/user/repair", 100)
    );
    assert_eq!((a.0, b.0), (200, 200));
    let mut outcomes = vec![
        a.1["outcome"].as_str().unwrap().to_owned(),
        b.1["outcome"].as_str().unwrap().to_owned(),
    ];
    outcomes.sort();
    assert_eq!(outcomes, ["already_correct", "repaired"]);
    let (_, q) = get(&app, "/queues/user/reconciliation").await;
    assert_eq!(q["is_consistent"], true);
    let queue: (i64, bool, bool) =
        sqlx::query_as("SELECT deficit,visit_funded,held FROM scheduler_user_queues")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(queue, (0, false, true));
    let (s, p) = repair(&app, "/repair-counters", 100).await;
    assert_eq!(s, 200);
    assert_eq!(
        p["previous"],
        json!({"pending":"3","in_flight":"1","unstarted":"1"})
    );
    assert_eq!(
        p["corrected"],
        json!({"pending":"1","in_flight":"0","unstarted":"0"})
    );
    assert_eq!(get(&app, "/reconciliation").await.1["is_consistent"], true);
    assert_eq!(
        repair(&app, "/repair-counters", 100).await.1,
        json!({"outcome":"already_correct","previous":null,"corrected":null})
    );
    let audits: Vec<(String, String)> =
        sqlx::query_as("SELECT actor,reason FROM scheduler_audit ORDER BY action")
            .fetch_all(&f.pool)
            .await?;
    assert_eq!(
        audits,
        vec![("authenticated-operator".into(), "operator-request".into()); 2]
    );
    assert_eq!(unrelated(&f).await, before);
    // A count-only repair preserves already-funded credit and head identity.
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2,deficit=2,visit_funded=true")
        .execute(&f.pool)
        .await?;
    assert_eq!(repair(&app, "/queues/user/repair", 100).await.0, 200);
    let queue: (i64, bool, Option<i64>) =
        sqlx::query_as("SELECT deficit,visit_funded,head_sequence FROM scheduler_user_queues")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(queue, (2, true, Some(1)));
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn incomplete_or_over_policy_recounts_refuse_without_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    seed_second(&f).await?;
    let app = support::reconciliation_router(&f.pool, true);
    let before = snapshot(&f).await;
    for path in [
        "/reconciliation?limit=1",
        "/queues/user/reconciliation?limit=1",
    ] {
        let (s, v) = get(&app, path).await;
        assert_eq!(s, 200);
        assert_eq!(v["complete"], false);
        assert_eq!(v["observed_pending"], 2);
        assert_eq!(v["pending_matches"], Value::Null);
        assert_eq!(v["is_consistent"], false);
    }
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(
            repair(&app, path, 1).await,
            (409, json!({"error":{"code":"incomplete"}}))
        );
    }
    assert_eq!(snapshot(&f).await, before);
    sqlx::query("UPDATE scheduler_partitions SET max_pending=1,max_user_pending=1")
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await;
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(
            repair(&app, path, 100).await,
            (409, json!({"error":{"code":"exceeds_limits"}}))
        );
    }
    assert_eq!(snapshot(&f).await, before);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn checks_are_read_only_include_expired_leases_and_preserve_scope()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, legacy) = support::setup_lifecycle().await?;
    sqlx::query("UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='token',claimed_at=clock_timestamp()-interval '2 minutes',lease_expires_at=clock_timestamp()-interval '1 minute',handoff_expires_at=clock_timestamp()-interval '90 seconds'").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET in_flight=1,unstarted=1")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight) VALUES ('sample','tenant','provider','empty',1)").execute(&f.pool).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    let app = support::reconciliation_router(&pool, false);
    let before = snapshot(&f).await;
    let (s, p) = get(&app, "/reconciliation").await;
    assert_eq!(s, 200);
    assert_eq!(p["observed_in_flight"], 1);
    assert_eq!(p["observed_unstarted"], 1);
    assert_eq!(p["is_consistent"], true);
    assert_eq!(
        get(&app, "/queues/user/reconciliation").await.1["is_consistent"],
        true
    );
    let (_, empty) = get(&app, "/queues/empty/reconciliation").await;
    assert_eq!(empty["stored_head_sequence"], Value::Null);
    assert_eq!(empty["observed_head_sequence"], Value::Null);
    assert_eq!(empty["is_consistent"], true);
    assert_eq!(get(&app, "/queues/missing/reconciliation").await.0, 404);
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(repair(&app, path, 100).await.0, 404);
        assert_eq!(repair(&legacy, path, 100).await.0, 404);
    }
    assert_eq!(snapshot(&f).await, before);
    pool.close().await;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn denied_wrong_scope_failed_audit_and_storage_errors_are_safe()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let app = support::reconciliation_router(&f.pool, true);
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count=2")
        .execute(&f.pool)
        .await?;
    let before = snapshot(&f).await;
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(
            send(
                &app,
                "POST",
                path,
                "synthetic-reader",
                Some(json!({"limit":100,"reason":"operator-request"}))
            )
            .await
            .0,
            403
        );
    }
    assert_eq!(repair(&app, "/queues/missing/repair", 100).await.0, 404);
    let wrong = ROOT.replace("provider", "other");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("{wrong}/repair-counters"))
                .header("authorization", "Bearer synthetic-operator")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"limit":100,"reason":"operator-request"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_eq!(snapshot(&f).await, before);
    sqlx::query("CREATE FUNCTION reject_repair_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic audit rejection'; END $$").execute(&f.pool).await?;
    sqlx::query("CREATE TRIGGER reject_repair_audit BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION reject_repair_audit()").execute(&f.pool).await?;
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(
            repair(&app, path, 100).await,
            (503, json!({"error":{"code":"unavailable"}}))
        );
        assert_eq!(snapshot(&f).await, before);
    }
    f.pool.close().await;
    for path in ["/reconciliation", "/queues/user/reconciliation"] {
        assert_eq!(get(&app, path).await.0, 503);
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn repairs_recount_after_waiting_for_the_partition_writer_lock()
-> Result<(), Box<dyn std::error::Error>> {
    for path in ["/repair-counters", "/queues/user/repair"] {
        let (f, _) = support::setup().await?;
        let app = support::reconciliation_router(&f.pool, true);
        sqlx::query("UPDATE scheduler_user_queues SET pending_count=3,next_sequence=3")
            .execute(&f.pool)
            .await?;
        sqlx::query("UPDATE scheduler_partitions SET pending_count=3")
            .execute(&f.pool)
            .await?;
        assert_eq!(get(&app, "/reconciliation").await.1["observed_pending"], 1);
        let mut tx = f.pool.begin().await?;
        sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        let task = tokio::spawn(async move { repair(&app, path, 100).await });
        tokio::time::timeout(std::time::Duration::from_secs(10),async{loop{
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT %FROM scheduler_partitions%')").fetch_one(&f.pool).await?;
            if waiting{break Ok::<(),sqlx::Error>(());}tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }}).await??;
        sqlx::query("INSERT INTO scheduler_jobs SELECT (jsonb_populate_record(NULL::scheduler_jobs,to_jsonb(j)||'{\"job_id\":\"second-job\",\"user_sequence\":2}'::jsonb)).* FROM scheduler_jobs j WHERE job_id='sample-job'").execute(&mut *tx).await?;
        tx.commit().await?;
        let (s, v) = task.await?;
        assert_eq!(s, 200);
        assert_eq!(v["previous"]["pending"], "3");
        assert_eq!(v["corrected"]["pending"], "2");
        let count:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE actor='authenticated-operator' AND reason='operator-request'").fetch_one(&f.pool).await?;
        assert_eq!(count, 1);
        let global: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(global, 1);
    }
    Ok(())
}
