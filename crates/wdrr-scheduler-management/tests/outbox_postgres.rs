mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use tower::ServiceExt;
const ROOT: &str = "/v1/outbox";
async fn read(app: &Router, path: &str, token: &str) -> (u16, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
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
    read(app, path, "synthetic-global-reader").await
}
async fn snapshot(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q) ORDER BY provider,effective_user) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p) ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'outbox',(SELECT jsonb_agg(to_jsonb(o) ORDER BY delivery_id) FROM scheduler_outbox o),'audit',(SELECT count(*) FROM scheduler_audit))::text").fetch_one(&f.pool).await.unwrap()
}
async fn seed(f: &support::PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO scheduler_partitions SELECT (jsonb_populate_record(NULL::scheduler_partitions,to_jsonb(p)||'{\"provider\":\"other\",\"pending_count\":0}'::jsonb)).* FROM scheduler_partitions p WHERE provider='provider'").execute(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence) VALUES ('sample','tenant','other','foreign-user',1,2)").execute(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs SELECT (jsonb_populate_record(NULL::scheduler_jobs,to_jsonb(j)||'{\"job_id\":\"foreign-job\",\"provider\":\"other\",\"effective_user\":\"foreign-user\",\"state\":\"succeeded\",\"transition_version\":1}'::jsonb)).* FROM scheduler_jobs j WHERE job_id='sample-job'").execute(&f.pool).await?;
    for (id, job, version) in [
        ("a", "sample-job", 1_i64),
        ("b", "foreign-job", 1),
        ("c", "sample-job", 2),
        ("published", "sample-job", 3),
    ] {
        sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body,created_at) VALUES ($1,$2,$3,'job.updated',1,$4,'1969-12-31T23:59:59.999999Z')").bind(id).bind(job).bind(version).bind(b"synthetic-secret-body".to_vec()).execute(&f.pool).await?;
    }
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=1,claim_expires_at=clock_timestamp()+interval '1 hour' WHERE delivery_id='b'").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=9223372036854775807,claim_expires_at=clock_timestamp()-interval '1 hour' WHERE delivery_id='c'").execute(&f.pool).await?;
    sqlx::query(
        "UPDATE scheduler_outbox SET published_at=clock_timestamp() WHERE delivery_id='published'",
    )
    .execute(&f.pool)
    .await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn empty_backlog_and_health_are_complete_read_only_observations()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, partition) = support::setup().await?;
    let app = partition.merge(support::outbox_router(&f.pool).reset_fallback());
    let before = snapshot(&f).await;
    assert_eq!(
        get(&app, &format!("{ROOT}/unpublished")).await,
        (200, json!({"deliveries":[],"next_after":null}))
    );
    let (s, h) = get(&app, &format!("{ROOT}/health")).await;
    assert_eq!(s, 200);
    assert_eq!(h["sample_limit"], 100);
    assert_eq!(h["sampled_count"], 0);
    assert_eq!(h["not_yet_eligible"], 0);
    assert_eq!(h["complete"], true);
    assert_eq!(h["oldest_created_at"], Value::Null);
    assert_eq!(
        read(
            &app,
            "/v1/partitions/sample/tenant/provider/health",
            "synthetic-reader"
        )
        .await
        .0,
        200
    );
    for path in ["unpublished?limit=bad", "health?limit=bad"] {
        assert_eq!(
            read(&app, &format!("{ROOT}/{path}"), "synthetic-reader")
                .await
                .0,
            403
        );
    }
    assert_eq!(snapshot(&f).await, before);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn tied_timestamp_pages_span_partitions_preserve_precision_and_allow_empty_continuation()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    seed(&f).await?;
    let app = support::outbox_router(&f.pool);
    let before = snapshot(&f).await;
    let (s, first) = get(&app, &format!("{ROOT}/unpublished?limit=2")).await;
    assert_eq!(s, 200);
    assert_eq!(first["deliveries"][0]["id"], "a");
    assert_eq!(first["deliveries"][1]["id"], "b");
    assert_eq!(first["deliveries"][1]["job_id"], "foreign-job");
    assert_eq!(
        first["next_after"],
        json!({"created_at":"1969-12-31T23:59:59.999999Z","delivery_id":"b"})
    );
    let after = "after_created_at=1969-12-31T23%3A59%3A59.999999Z&after_delivery_id=b";
    let (s, last) = get(&app, &format!("{ROOT}/unpublished?limit=2&{after}")).await;
    assert_eq!(s, 200);
    assert_eq!(last["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(last["deliveries"][0]["id"], "c");
    assert_eq!(last["next_after"], Value::Null);
    let (_, full) = get(&app, &format!("{ROOT}/unpublished?limit=1&{after}")).await;
    assert_eq!(full["next_after"]["delivery_id"], "c");
    let (_, empty) = get(
        &app,
        &format!(
            "{ROOT}/unpublished?limit=1&{}",
            after.replace("delivery_id=b", "delivery_id=c")
        ),
    )
    .await;
    assert_eq!(empty, json!({"deliveries":[],"next_after":null}));
    for forbidden in [
        "synthetic-secret-body",
        "claim_generation",
        "lease_token",
        "claim_owner",
    ] {
        assert!(!first.to_string().contains(forbidden));
    }
    assert_eq!(snapshot(&f).await, before);
    sqlx::query("UPDATE scheduler_outbox SET published_at=clock_timestamp() WHERE delivery_id='a'")
        .execute(&f.pool)
        .await?;
    let (_, continued) = get(
        &app,
        &format!(
            "{ROOT}/unpublished?limit=1&{}",
            after.replace("delivery_id=b", "delivery_id=a")
        ),
    )
    .await;
    assert_eq!(continued["deliveries"][0]["id"], "b");
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn bounded_health_classifies_prefix_without_mutation_and_supports_read_only_connections()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    seed(&f).await?;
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
    let app = support::outbox_router(&pool);
    let before = snapshot(&f).await;
    let (s, h) = get(&app, &format!("{ROOT}/health?limit=2")).await;
    assert_eq!(s, 200);
    assert_eq!(h["sampled_count"], 2);
    assert_eq!(h["complete"], false);
    assert_eq!(h["ready_to_claim"], 1);
    assert_eq!(h["claimed"], 1);
    assert_eq!(h["generation_exhausted"], 0);
    let (_, h) = get(&app, &format!("{ROOT}/health?limit=3")).await;
    assert_eq!(h["complete"], true);
    assert_eq!(h["generation_exhausted"], 1);
    assert_eq!(h["oldest_created_at"], "1969-12-31T23:59:59.999999Z");
    assert_eq!(get(&app, &format!("{ROOT}/unpublished")).await.0, 200);
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=1,claim_expires_at=clock_timestamp()+interval '1 hour' WHERE delivery_id='a'").execute(&f.pool).await?;
    let (_, h) = get(&app, &format!("{ROOT}/health?limit=1")).await;
    assert_eq!(h["complete"], false);
    assert_eq!(h["ready_to_claim"], 0);
    assert_eq!(h["claimed"], 1);
    // The only state change above is the deliberate fixture claim.
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=0,claim_expires_at=NULL WHERE delivery_id='a'").execute(&f.pool).await?;
    assert_eq!(snapshot(&f).await, before);
    sqlx::query("UPDATE scheduler_outbox SET created_at=statement_timestamp()+interval '1 hour' WHERE delivery_id='a'").execute(&f.pool).await?;
    let skewed = snapshot(&f).await;
    let (status, health) = get(&app, &format!("{ROOT}/health")).await;
    assert_eq!(status, 200);
    assert_eq!(health["complete"], true);
    assert_eq!(health["not_yet_eligible"], 1);
    assert_eq!(health["ready_to_claim"], 0);
    assert_eq!(snapshot(&f).await, skewed);
    pool.close().await;
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn closed_storage_is_sanitized_and_partition_constructors_do_not_enable_global_reads()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, partition) = support::setup_lifecycle().await?;
    for path in ["unpublished", "health"] {
        assert_eq!(get(&partition, &format!("{ROOT}/{path}")).await.0, 404);
    }
    let app = support::outbox_router(&f.pool);
    f.pool.close().await;
    for path in ["unpublished", "health"] {
        assert_eq!(
            get(&app, &format!("{ROOT}/{path}")).await,
            (503, json!({"error":{"code":"unavailable"}}))
        );
    }
    Ok(())
}
