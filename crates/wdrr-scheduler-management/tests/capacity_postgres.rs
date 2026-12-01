mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use tower::ServiceExt;
async fn send(app: &Router, repair: bool, limit: u16) -> (u16, Value) {
    let (method, path, token, b) = if repair {
        (
            "POST",
            "/v1/capacity/repair".to_owned(),
            "synthetic-capacity-operator",
            json!({"limit":limit,"reason":"operator-request"}).to_string(),
        )
    } else {
        (
            "GET",
            format!("/v1/capacity/reconciliation?limit={limit}"),
            "synthetic-capacity-reader",
            String::new(),
        )
    };
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(b))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.headers()["cache-control"], "no-store");
    (
        r.status().as_u16(),
        serde_json::from_slice(&to_bytes(r.into_body(), 100000).await.unwrap()).unwrap(),
    )
}
async fn unrelated(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q) ORDER BY effective_user) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p) ORDER BY provider) FROM scheduler_partitions p),'rates',(SELECT jsonb_agg(to_jsonb(r)) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(to_jsonb(o)) FROM scheduler_outbox o))::text").fetch_one(&f.pool).await.unwrap()
}
async fn seed(f: &support::PostgresFixture) {
    sqlx::query("INSERT INTO scheduler_partitions SELECT (jsonb_populate_record(NULL::scheduler_partitions,to_jsonb(p)||'{\"provider\":\"other\"}'::jsonb)).* FROM scheduler_partitions p").execute(&f.pool).await.unwrap();
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count) VALUES('sample','tenant','other','user',1,2,1,1)").execute(&f.pool).await.unwrap();
    sqlx::query("INSERT INTO scheduler_jobs SELECT (jsonb_populate_record(NULL::scheduler_jobs,to_jsonb(j)||'{\"provider\":\"other\",\"job_id\":\"other-job\"}'::jsonb)).* FROM scheduler_jobs j").execute(&f.pool).await.unwrap();
    sqlx::query("UPDATE scheduler_capacity SET pending_count=7")
        .execute(&f.pool)
        .await
        .unwrap();
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn global_detect_refuse_repair_recheck_repeat_and_audit()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    seed(&f).await;
    let a = support::capacity_router(&f.pool, true);
    let before = unrelated(&f).await;
    let (s, b) = send(&a, false, 1).await;
    assert_eq!(s, 200);
    assert_eq!(b["observed_pending"], 2);
    assert!(b["pending_matches"].is_null());
    assert_eq!(b["complete"], false);
    assert_eq!(send(&a, true, 1).await.0, 409);
    let (s, b) = send(&a, false, 100).await;
    assert_eq!(s, 200);
    assert_eq!(b["stored_pending"], "7");
    assert_eq!(b["observed_pending"], 2);
    assert_eq!(b["is_consistent"], false);
    let (first, second) = tokio::join!(send(&a, true, 100), send(&a, true, 100));
    assert_eq!(first.0, 200);
    assert_eq!(second.0, 200);
    let repaired = if first.1["outcome"] == "repaired" {
        assert_eq!(second.1["outcome"], "already_correct");
        first.1
    } else {
        assert_eq!(first.1["outcome"], "already_correct");
        second.1
    };
    assert_eq!(repaired["previous"], "7");
    assert_eq!(repaired["corrected"], "2");
    assert_eq!(send(&a, false, 100).await.1["is_consistent"], true);
    assert_eq!(send(&a, true, 100).await.1["outcome"], "already_correct");
    let audit:(String,String,String,i64,i64,i64)=sqlx::query_as("SELECT scope,actor,reason,previous_pending_count,corrected_pending_count,(SELECT count(*) FROM scheduler_audit WHERE action='global-capacity-repaired') FROM scheduler_audit WHERE action='global-capacity-repaired'").fetch_one(&f.pool).await?;
    assert_eq!(
        audit,
        (
            "global".into(),
            "authenticated-capacity-actor".into(),
            "operator-request".into(),
            7,
            2,
            1
        )
    );
    assert_eq!(before, unrelated(&f).await);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn audit_rollback_policy_refusal_and_missing_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    seed(&f).await;
    let a = support::capacity_router(&f.pool, true);
    sqlx::query("UPDATE scheduler_capacity SET pending_count=0,max_pending=1")
        .execute(&f.pool)
        .await?;
    assert_eq!(send(&a, true, 100).await.0, 409);
    sqlx::query("UPDATE scheduler_capacity SET max_pending=100,pending_count=7")
        .execute(&f.pool)
        .await?;
    sqlx::query("DROP TABLE scheduler_audit")
        .execute(&f.pool)
        .await?;
    assert_eq!(send(&a, true, 100).await.0, 503);
    let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(pending, 7);
    sqlx::query("DELETE FROM scheduler_capacity")
        .execute(&f.pool)
        .await?;
    assert_eq!(send(&a, false, 100).await.0, 404);
    assert_eq!(send(&a, true, 100).await.0, 404);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn recount_after_waiting_on_global_writer() -> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=7")
        .execute(&f.pool)
        .await?;
    let a = support::capacity_router(&f.pool, true);
    let mut writer = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let task = tokio::spawn(async move { send(&a, true, 100).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() \
                 AND wait_event_type='Lock' AND query LIKE \
                 'SELECT pending_count, max_pending FROM scheduler_capacity%'",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap();
            if waiting > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await?;
    sqlx::query("UPDATE scheduler_jobs SET state='succeeded'")
        .execute(&mut *writer)
        .await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=6")
        .execute(&mut *writer)
        .await?;
    writer.commit().await?;
    let (s, b) = task.await?;
    assert_eq!(s, 200);
    assert_eq!(b["previous"], "6");
    assert_eq!(b["corrected"], "0");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn check_works_with_read_only_connections_and_changes_no_state()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let before = unrelated(&f).await;
    let capacity_before: String =
        sqlx::query_scalar("SELECT to_jsonb(c)::text FROM scheduler_capacity c")
            .fetch_one(&f.pool)
            .await?;
    let audits_before: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(f.pool.connect_options().as_ref().clone())
        .await?;
    let a = support::capacity_router(&pool, false);
    let (s, b) = send(&a, false, 100).await;
    assert_eq!(s, 200);
    assert_eq!(b["is_consistent"], true);
    assert_eq!(send(&a, true, 100).await.0, 404);
    assert_eq!(before, unrelated(&f).await);
    let capacity_after: String =
        sqlx::query_scalar("SELECT to_jsonb(c)::text FROM scheduler_capacity c")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(capacity_before, capacity_after);
    let audits_after: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(audits_before, audits_after);
    pool.close().await;
    Ok(())
}
