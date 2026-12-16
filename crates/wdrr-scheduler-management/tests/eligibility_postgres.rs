mod support;
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
use wdrr_scheduler_postgres::PostgresInspectionRepository;
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
async fn snapshot(f: &support::PostgresFixture) -> String {
    sqlx::query_scalar("SELECT jsonb_build_object('queues',(SELECT jsonb_agg(to_jsonb(q) ORDER BY ring_position) FROM scheduler_user_queues q),'jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY job_id) FROM scheduler_jobs j),'partitions',(SELECT jsonb_agg(to_jsonb(p)) FROM scheduler_partitions p),'rates',(SELECT jsonb_agg(to_jsonb(r)) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(to_jsonb(o)) FROM scheduler_outbox o),'capacity',(SELECT to_jsonb(c) FROM scheduler_capacity c),'audits',(SELECT count(*) FROM scheduler_audit))::text").fetch_one(&f.pool).await.unwrap()
}
async fn add(f: &support::PostgresFixture, user: &str, state: &str, held: bool, ready: &str) {
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count,held) VALUES('sample','tenant','provider',$1,1,2,1,1,$2)").bind(user).bind(held).execute(&f.pool).await.unwrap();
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,ready_at,expires_at) VALUES($1,'sample','tenant','provider',$1,1,$1,1,'inline',1,''::bytea,$2,statement_timestamp()+$3::interval,statement_timestamp()+interval '1 hour')").bind(user).bind(state).bind(ready).execute(&f.pool).await.unwrap();
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn bounded_prefix_blockers_age_scope_and_corrupt_lookahead()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    sqlx::query("UPDATE scheduler_jobs SET ready_at=statement_timestamp()-interval '2 minutes'")
        .execute(&f.pool)
        .await?;
    add(&f, "held", "pending", true, "-3 minutes").await;
    add(&f, "future", "retry_wait", false, "1 hour").await;
    add(&f, "due", "retry_wait", false, "-4 minutes").await;
    // Missing stored head in a lookahead must not invalidate the classified prefix.
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count) VALUES('sample','tenant','provider','broken',1,2,1,1)").execute(&f.pool).await?;
    let before = snapshot(&f).await;
    let r = PostgresInspectionRepository::new(f.pool.clone());
    let partial = r
        .partition_eligibility(&key(), EligibilityLimit::new(1)?)
        .await?
        .unwrap();
    assert!(!partial.complete);
    assert_eq!(partial.sampled_count, 1);
    assert_eq!(partial.eligible_count, 1);
    assert!(partial.blockers.is_empty());
    assert!(
        partial
            .observed_at
            .duration_since(partial.oldest_eligible_ready_at.unwrap())?
            >= Duration::from_secs(120)
    );
    let all = r
        .partition_eligibility(&key(), EligibilityLimit::new(4)?)
        .await?
        .unwrap();
    assert!(!all.complete);
    assert_eq!(all.sampled_count, 4);
    assert_eq!(all.eligible_count, 2);
    assert!(all.blockers.contains(&EligibilityBlockCount {
        blocker: QueueDispatchBlock::QueueHeld,
        count: 1
    }));
    assert!(all.blockers.contains(&EligibilityBlockCount {
        blocker: QueueDispatchBlock::NotYetAvailable,
        count: 1
    }));
    assert!(
        all.observed_at
            .duration_since(all.oldest_eligible_ready_at.unwrap())?
            >= Duration::from_secs(240)
    );
    assert_eq!(
        r.partition_eligibility(&key(), EligibilityLimit::new(5)?)
            .await,
        Err(InspectionError::InconsistentState)
    );
    let mut other = key();
    other.provider = ProviderId::new("other")?;
    assert!(
        r.partition_eligibility(&other, EligibilityLimit::new(100)?)
            .await?
            .is_none()
    );
    assert_eq!(before, snapshot(&f).await);
    sqlx::query("DELETE FROM scheduler_user_queues WHERE effective_user='broken'")
        .execute(&f.pool)
        .await?;
    let all = r
        .partition_eligibility(&key(), EligibilityLimit::new(4)?)
        .await?
        .unwrap();
    assert!(all.complete);
    sqlx::query("UPDATE scheduler_partitions SET mode='paused',in_flight=max_in_flight,unstarted=max_unstarted,provider_next_slot_at=statement_timestamp()+interval '1 hour'").execute(&f.pool).await?;
    let b = r
        .partition_eligibility(&key(), EligibilityLimit::new(100)?)
        .await?
        .unwrap();
    assert_eq!(b.eligible_count, 0);
    assert!(b.oldest_eligible_ready_at.is_none());
    for blocker in [
        QueueDispatchBlock::PartitionInactive,
        QueueDispatchBlock::ProviderConcurrency,
        QueueDispatchBlock::UnstartedCapacity,
        QueueDispatchBlock::ProviderRate,
    ] {
        assert!(
            b.blockers
                .contains(&EligibilityBlockCount { blocker, count: 4 })
        );
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shared_rate_scopes_retries_leases_and_drain_match_queue_diagnostics()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let r = PostgresInspectionRepository::new(f.pool.clone());
    for (scope, tenant, provider) in [
        ("provider", "tenant", "provider"),
        ("tenant", "tenant", ""),
        ("namespace", "", ""),
    ] {
        sqlx::query("UPDATE scheduler_partitions SET user_rate_scope=$1")
            .bind(scope)
            .execute(&f.pool)
            .await?;
        sqlx::query("DELETE FROM scheduler_user_rates")
            .execute(&f.pool)
            .await?;
        sqlx::query("INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) VALUES($1,'sample',$2,$3,'user',2000,statement_timestamp()+interval '1 hour')").bind(scope).bind(tenant).bind(provider).execute(&f.pool).await?;
        let b = r
            .partition_eligibility(&key(), EligibilityLimit::new(100)?)
            .await?
            .unwrap();
        assert_eq!(b.eligible_count, 0);
        for blocker in [
            QueueDispatchBlock::UserRate,
            QueueDispatchBlock::UserRatePolicyMismatch,
        ] {
            assert!(
                b.blockers
                    .contains(&EligibilityBlockCount { blocker, count: 1 })
            );
        }
    }
    sqlx::query("DELETE FROM scheduler_user_rates")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_partitions SET mode='draining'")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait',ready_at=statement_timestamp()-interval '1 minute'").execute(&f.pool).await?;
    assert_eq!(
        r.partition_eligibility(&key(), EligibilityLimit::new(100)?)
            .await?
            .unwrap()
            .eligible_count,
        1
    );
    sqlx::query("UPDATE scheduler_jobs SET state='leased',lease_owner='worker',lease_token='synthetic',claimed_at=statement_timestamp()-interval '5 minutes',lease_expires_at=statement_timestamp()-interval '1 minute',handoff_expires_at=statement_timestamp()-interval '2 minutes',cancellation_requested=true").execute(&f.pool).await?;
    let b = r
        .partition_eligibility(&key(), EligibilityLimit::new(100)?)
        .await?
        .unwrap();
    assert_eq!(b.eligible_count, 0);
    for blocker in [
        QueueDispatchBlock::HeadLeased,
        QueueDispatchBlock::CancellationRequested,
    ] {
        assert!(
            b.blockers
                .contains(&EligibilityBlockCount { blocker, count: 1 })
        );
    }
    sqlx::query("UPDATE scheduler_jobs SET expires_at=statement_timestamp()-interval '1 minute'")
        .execute(&f.pool)
        .await?;
    assert!(
        r.partition_eligibility(&key(), EligibilityLimit::new(100)?)
            .await?
            .unwrap()
            .blockers
            .contains(&EligibilityBlockCount {
                blocker: QueueDispatchBlock::BusinessDeadline,
                count: 1
            })
    );
    Ok(())
}
struct Policy;
impl ManagementAuthorizer for Policy {
    fn authorize<'a>(&'a self, token: &'a str, t: &'a ManagementTarget) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            assert_eq!(t.operation, ManagementOperation::InspectEligibility);
            assert!(t.effective_user.is_none());
            assert!(t.job_id.is_none());
            if token != "eligibility" {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("reader").unwrap())
        })
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn http_read_only_empty_and_exact_observations_preserve_state()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let before = snapshot(&f).await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|c, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(c)
                    .await?;
                Ok(())
            })
        })
        .connect_with(f.pool.connect_options().as_ref().clone())
        .await?;
    let app = partition_eligibility_router(
        Arc::new(Policy),
        Arc::new(PostgresInspectionRepository::new(pool.clone())),
    );
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/partitions/sample/tenant/provider/eligibility?limit=1")
                .header("authorization", "Bearer eligibility")
                .body(Body::empty())
                .unwrap(),
        )
        .await?;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let b: Value = serde_json::from_slice(&to_bytes(response.into_body(), 100000).await?)?;
    assert_eq!(b["eligible_count"], 1);
    assert_eq!(b["complete"], true);
    assert!(b["oldest_eligible_ready_age_us"].is_string());
    assert_eq!(before, snapshot(&f).await);
    pool.close().await;
    sqlx::query("UPDATE scheduler_jobs SET state='succeeded'")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=0,head_sequence=NULL")
        .execute(&f.pool)
        .await?;
    let empty = PostgresInspectionRepository::new(f.pool.clone())
        .partition_eligibility(&key(), EligibilityLimit::new(100)?)
        .await?
        .unwrap();
    assert!(empty.complete);
    assert_eq!(empty.sampled_count, 0);
    assert_eq!(empty.eligible_count, 0);
    assert!(empty.oldest_eligible_ready_at.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn sparse_dense_plans_bound_candidates_before_indexed_head_lookups()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count) SELECT 'sample','tenant','provider','plan-user-'||i,1,2,CASE WHEN i<=100 THEN 1 ELSE NULL END,CASE WHEN i<=100 THEN 1 ELSE 0 END FROM generate_series(2,10000)i").execute(&f.pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET next_sequence=10002 WHERE effective_user='user'")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) SELECT 'history-'||i,'sample','tenant','provider','user',i,'history-'||i,1,'inline',1,''::bytea,'succeeded',statement_timestamp()+interval '1 hour' FROM generate_series(2,10001)i").execute(&f.pool).await?;
    for profile in ["sparse", "dense"] {
        if profile == "dense" {
            sqlx::query("UPDATE scheduler_user_queues SET pending_count=1,head_sequence=1")
                .execute(&f.pool)
                .await?;
        }
        sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) SELECT effective_user,namespace,tenant,provider,effective_user,1,effective_user,1,'inline',1,''::bytea,'pending',statement_timestamp()+interval '1 hour' FROM scheduler_user_queues WHERE effective_user<>'user' AND pending_count>0 ON CONFLICT DO NOTHING").execute(&f.pool).await?;
        sqlx::query("ANALYZE scheduler_user_queues")
            .execute(&f.pool)
            .await?;
        sqlx::query("ANALYZE scheduler_jobs")
            .execute(&f.pool)
            .await?;
        let query = format!(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) {}",
            include_str!(
                "../../wdrr-scheduler-postgres/src/inspection/sql/partition_eligibility.sql"
            )
        );
        let plan: Value = sqlx::query_scalar(&query)
            .bind("sample")
            .bind("tenant")
            .bind("provider")
            .bind(101_i64)
            .fetch_one(&f.pool)
            .await?;
        eprintln!(
            "ELIGIBILITY_PLAN {profile} {}",
            serde_json::to_string(&plan)?
        );
        fn inspect(v: &Value, indexes: &mut Vec<String>, probes: &mut [u64; 2]) {
            if let Some(index) = v["Index Name"].as_str() {
                indexes.push(index.to_owned());
                if v["Relation Name"] == "scheduler_jobs" {
                    let lease = index == "scheduler_jobs_one_lease_per_fifo";
                    probes[usize::from(lease)] += v["Actual Loops"].as_u64().unwrap();
                }
            }
            if let Some(children) = v["Plans"].as_array() {
                for child in children {
                    inspect(child, indexes, probes)
                }
            }
        }
        let mut indexes = Vec::new();
        let mut probes = [0; 2];
        inspect(&plan[0]["Plan"], &mut indexes, &mut probes);
        assert!(
            indexes
                .iter()
                .any(|i| i == "scheduler_inspect_active_queues"),
            "{indexes:?}"
        );
        assert!(
            probes.iter().all(|n| (1..=101).contains(n)),
            "expected bounded FIFO head and lease probes: {indexes:?} {probes:?}"
        );
        // Both profiles return at most budget + one queues through bounded head probes.
        assert!(plan[0]["Plan"]["Actual Rows"].as_u64().unwrap() <= 101);
        let repository = PostgresInspectionRepository::new(f.pool.clone());
        let report = repository
            .partition_eligibility(&key(), EligibilityLimit::new(100)?)
            .await?
            .unwrap();
        assert_eq!(report.sampled_count, 100);
        assert_eq!(report.complete, profile == "sparse");
    }
    Ok(())
}
