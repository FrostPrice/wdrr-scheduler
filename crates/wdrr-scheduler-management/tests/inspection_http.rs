use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
const ROOT: &str = "/v1/partitions/sample/tenant/provider";
struct Policy;
impl ManagementAuthorizer for Policy {
    fn authorize<'a>(
        &'a self,
        bearer: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            if bearer == "offline" {
                return Err(AuthorizationError::Unavailable);
            }
            if bearer != "reader" {
                return Err(AuthorizationError::Unauthenticated);
            }
            if target.partition.provider.as_str() != "provider"
                || target
                    .effective_user
                    .as_ref()
                    .is_some_and(|u| u.as_str() != "user")
            {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("reader-actor").unwrap())
        })
    }
}
#[derive(Default)]
struct Repo {
    calls: AtomicUsize,
}
impl PartitionHealthInspectionRepository for Repo {
    fn partition_health<'a>(
        &'a self,
        p: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if p.tenant.as_str() == "missing" {
                return Ok(None);
            }
            if p.tenant.as_str() == "offline" {
                return Err(InspectionError::Unavailable);
            }
            if p.tenant.as_str() == "corrupt" {
                return Err(InspectionError::InconsistentState);
            }
            Ok(Some(PartitionHealth {
                partition: PartitionSummary {
                    display_alias: Some(DisplayAlias::new("Sample provider").unwrap()),
                    key: p.clone(),
                    mode: PartitionMode::Draining,
                    user_rate_scope: UserRateScope::ProviderOnly,
                    pending_count: i64::MAX as u64,
                    max_pending: i64::MAX as u64,
                    max_user_pending: 1,
                    in_flight: 0,
                    max_in_flight: 2,
                    unstarted: 0,
                    max_unstarted: 1,
                    coordinator_fence: Some(SchedulerFence::new(i64::MAX as u64).unwrap()),
                    coordinator_expires_at: None,
                },
                observed_at: UNIX_EPOCH - Duration::from_millis(1),
                coordinator_owner: None,
                coordinator_status: CoordinatorStatus::Unowned,
                provider_start_interval: Duration::from_micros(1000),
                provider_next_slot_at: None,
                provider_rate_version: 1,
                provider_concurrency_version: 1,
                unstarted_capacity_version: 1,
                dispatch_blockers: vec![],
            }))
        })
    }
}
impl ActiveQueueInspectionRepository for Repo {
    fn active_queues<'a>(
        &'a self,
        _: &'a PartitionKey,
        page: &'a ActiveQueuePage,
    ) -> InspectionFuture<'a, Option<ActiveQueueSnapshot>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(page.limit() <= 100);
            Ok(Some(ActiveQueueSnapshot {
                observed_at: UNIX_EPOCH,
                queues: vec![],
                next_after_ring_position: None,
            }))
        })
    }
}
impl QueueDispatchInspectionRepository for Repo {
    fn queue_dispatch<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<QueueDispatchSnapshot>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        })
    }
}
async fn get(repo: Arc<Repo>, path: &str, token: Option<&str>) -> (StatusCode, Value) {
    let router = partition_inspection_router(Arc::new(Policy), repo);
    let mut request = Request::builder().uri(path);
    if let Some(token) = token {
        request = request.header("Authorization", format!("Bearer {token}"));
    }
    let response = router
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(response.headers()["cache-control"], "no-store");
    if status == StatusCode::UNAUTHORIZED {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let body = to_bytes(response.into_body(), 100_000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
#[tokio::test]
async fn denied_reads_never_reach_storage() {
    let repo = Arc::new(Repo::default());
    for (path, token, status) in [
        (format!("{ROOT}/health"), None, 401),
        (format!("{ROOT}/queues"), Some("bad"), 401),
        (format!("{ROOT}/health"), Some("offline"), 503),
        (
            "/v1/partitions/sample/tenant/other/health".into(),
            Some("reader"),
            403,
        ),
        (format!("{ROOT}/queues/other/dispatch"), Some("reader"), 403),
    ] {
        assert_eq!(get(repo.clone(), &path, token).await.0.as_u16(), status);
    }
    assert_eq!(repo.calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn wide_integers_and_pre_epoch_times_are_exact() {
    let (status, v) = get(
        Arc::new(Repo::default()),
        &format!("{ROOT}/health"),
        Some("reader"),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(v["partition"]["pending_count"], "9223372036854775807");
    assert_eq!(v["partition"]["coordinator_fence"], "9223372036854775807");
    assert_eq!(v["observed_at"], "1969-12-31T23:59:59.999Z");
    assert_eq!(v["partition"]["mode"], "draining");
    assert_eq!(v["partition"]["display_alias"], "Sample provider");
}
#[tokio::test]
async fn bounded_queries_reject_unknown_duplicate_and_noncanonical_values() {
    let repo = Arc::new(Repo::default());
    for query in [
        "limit=0",
        "limit=101",
        "limit=1&limit=2",
        "unexpected=x",
        "after_ring_position=0",
        "after_ring_position=01",
        "after_ring_position=%2B1",
        "after_ring_position=9223372036854775808",
        "user_match=",
        "user_match=one&user_match=two",
        "user_match=%00",
    ] {
        assert_eq!(
            get(
                repo.clone(),
                &format!("{ROOT}/queues?{query}"),
                Some("reader")
            )
            .await
            .0,
            400
        );
    }
    assert_eq!(repo.calls.load(Ordering::SeqCst), 0);
    let (status, v) = get(
        repo.clone(),
        &format!("{ROOT}/queues?limit=100&after_ring_position=9223372036854775807"),
        Some("reader"),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(v["queues"], serde_json::json!([]));
    assert_eq!(v["next_after_ring_position"], Value::Null);
}
#[tokio::test]
async fn storage_and_routing_errors_are_sanitized() {
    for (tenant, status, code) in [
        ("missing", 404, "not_found"),
        ("offline", 503, "unavailable"),
        ("corrupt", 500, "inconsistent_state"),
    ] {
        let (s, v) = get(
            Arc::new(Repo::default()),
            &format!("/v1/partitions/sample/{tenant}/provider/health"),
            Some("reader"),
        )
        .await;
        assert_eq!(s.as_u16(), status);
        assert_eq!(v, serde_json::json!({"error":{"code":code}}));
    }
    assert_eq!(
        get(Arc::new(Repo::default()), "/unknown", None).await.0,
        404
    );
    let response = partition_inspection_router(Arc::new(Policy), Arc::new(Repo::default()))
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("{ROOT}/health"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 405);
    assert_eq!(response.headers()["cache-control"], "no-store");
}
