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
    health: Option<PartitionHealth>,
    queues: Vec<UserQueueSummary>,
    next: Option<u64>,
}
impl PartitionHealthInspectionRepository for Repo {
    fn partition_health<'a>(
        &'a self,
        p: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(h) = &self.health {
                return Ok(Some(h.clone()));
            }
            if p.tenant.as_str() == "missing" {
                return Ok(None);
            }
            if p.tenant.as_str() == "offline" {
                return Err(InspectionError::Unavailable);
            }
            if p.tenant.as_str() == "corrupt" {
                return Err(InspectionError::InconsistentState);
            }
            let mut key = p.clone();
            if key.tenant.as_str() == "wrong" {
                key.tenant = TenantId::new("other").unwrap();
            }
            Ok(Some(PartitionHealth {
                partition: PartitionSummary {
                    display_alias: Some(DisplayAlias::new("Sample provider").unwrap()),
                    key,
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
                queues: self.queues.clone(),
                next_after_ring_position: self.next,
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
            Ok(self.queues.first().map(|q| QueueDispatchSnapshot {
                queue: q.clone(),
                observed_at: UNIX_EPOCH,
                partition_mode: PartitionMode::Active,
                user_rate_scope: UserRateScope::ProviderOnly,
                provider_start_interval: Duration::from_secs(1),
                user_start_interval: Duration::from_secs(1),
                stored_user_start_interval: None,
                provider_next_slot_at: None,
                user_next_allowed_at: None,
                in_flight: 0,
                max_in_flight: 2,
                unstarted: 0,
                max_unstarted: 1,
                quantum: 1,
                max_deficit: 2,
                blockers: vec![],
            }))
        })
    }
}
fn queue() -> UserQueueSummary {
    UserQueueSummary {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        display_alias: Some(DisplayAlias::new("alias").unwrap()),
        ring_position: 3,
        weight: Weight::new(1).unwrap(),
        deficit: 0,
        visit_funded: false,
        pending_count: 1,
        held: false,
        head: Some(HeadJobSummary {
            id: JobId::new("job").unwrap(),
            sequence: 1,
            cost: JobCost::new(1).unwrap(),
            state: StoredJobState::Pending,
            ready_at: UNIX_EPOCH,
            expires_at: UNIX_EPOCH + Duration::from_secs(60),
        }),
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
async fn health_requires_exact_blockers_and_representable_stored_fields() {
    use PartitionDispatchBlock as Block;
    let mut observation = Repo::default()
        .partition_health(&queue().partition)
        .await
        .unwrap()
        .unwrap();
    observation.partition.mode = PartitionMode::Paused;
    observation.partition.pending_count = 0;
    observation.partition.in_flight = 3;
    observation.partition.unstarted = 1;
    observation.provider_next_slot_at = Some(UNIX_EPOCH);
    observation.dispatch_blockers = vec![
        Block::ProviderRate,
        Block::UnstartedCapacity,
        Block::ProviderConcurrency,
        Block::Paused,
        Block::NoPendingWork,
    ];
    let repo = |h| {
        Arc::new(Repo {
            health: Some(h),
            ..Repo::default()
        })
    };
    let path = format!("{ROOT}/health");
    // Stored counters can drift, and a lowered concurrency limit can be
    // below the existing reservations. This endpoint does not reconcile.
    let (status, data) = get(repo(observation.clone()), &path, Some("reader")).await;
    assert_eq!(status, 200);
    assert_eq!(data["dispatch_blockers"].as_array().unwrap().len(), 5);
    let corruptions: &[fn(&mut PartitionHealth)] = &[
        |h| h.dispatch_blockers.clear(),
        |h| h.dispatch_blockers[0] = Block::Paused,
        |h| h.dispatch_blockers.push(Block::Paused),
        |h| h.provider_next_slot_at = Some(h.observed_at),
        |h| h.partition.max_pending = u64::MAX,
        |h| h.partition.max_user_pending = u64::MAX,
        |h| h.partition.in_flight = u32::MAX,
        |h| h.provider_rate_version = u64::MAX,
        |h| h.provider_concurrency_version = u64::MAX,
        |h| h.unstarted_capacity_version = u64::MAX,
        |h| {
            h.partition.max_pending = 1;
            h.partition.pending_count = 2;
            h.dispatch_blockers.retain(|b| *b != Block::NoPendingWork);
        },
    ];
    for corrupt in corruptions {
        let mut h = observation.clone();
        corrupt(&mut h);
        let (status, data) = get(repo(h), &path, Some("reader")).await;
        assert_eq!(status, 500);
        assert_eq!(
            data,
            serde_json::json!({"error":{"code":"inconsistent_state"}})
        );
    }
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
        "user_match=%FF",
        "user_match=missing%2",
        "user_match=%xyz",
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
    let path = "/v1/partitions/sample/percent%/provider/health";
    assert_eq!(get(repo.clone(), path, Some("reader")).await.0, 400);
    assert_eq!(
        get(repo.clone(), &path.replace('%', "%25"), Some("reader"))
            .await
            .0,
        200
    );
    assert_eq!(
        get(repo, &format!("{ROOT}/queues?user_match=%FF"), None)
            .await
            .0,
        401
    );
}
#[tokio::test]
async fn storage_and_routing_errors_are_sanitized() {
    for (tenant, status, code) in [
        ("missing", 404, "not_found"),
        ("offline", 503, "unavailable"),
        ("corrupt", 500, "inconsistent_state"),
        ("wrong", 500, "inconsistent_state"),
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

#[tokio::test]
async fn queue_responses_must_match_authorized_scope_and_page() {
    let mut other = queue();
    other.partition.tenant = TenantId::new("other").unwrap();
    let mut wrong_user = queue();
    wrong_user.effective_user = EffectiveUserId::new("other").unwrap();
    wrong_user.ring_position = 4;
    let duplicate_head = wrong_user.clone();
    wrong_user.head.as_mut().unwrap().id = JobId::new("other-job").unwrap();
    let mut duplicate = queue();
    duplicate.ring_position = 4;
    duplicate.head.as_mut().unwrap().id = JobId::new("other-job").unwrap();
    let mut inactive = queue();
    inactive.pending_count = 0;
    inactive.head = None;
    let q = queue();
    for (suffix, queues, next) in [
        ("/user/dispatch", vec![wrong_user.clone()], None),
        ("/user/dispatch", vec![other.clone()], None),
        ("", vec![other], None),
        ("", vec![inactive], None),
        ("?user_match=other", vec![q.clone()], None),
        ("?after_ring_position=3", vec![q.clone()], None),
        ("?limit=1", vec![q.clone(), wrong_user.clone()], None),
        ("?limit=1", vec![q.clone()], Some(4)),
        ("?limit=2", vec![q.clone()], Some(3)),
        ("", vec![wrong_user, q.clone()], None),
        ("", vec![q.clone(), duplicate_head], None),
        ("", vec![q.clone(), duplicate], None),
    ] {
        let repo = Repo {
            queues,
            next,
            ..Repo::default()
        };
        let (status, v) = get(
            Arc::new(repo),
            &format!("{ROOT}/queues{suffix}"),
            Some("reader"),
        )
        .await;
        assert_eq!(status, 500, "{suffix}");
        assert_eq!(
            v,
            serde_json::json!({"error":{"code":"inconsistent_state"}})
        );
    }
    for filter in ["user", "alias"] {
        let repo = Repo {
            queues: vec![q.clone()],
            next: Some(3),
            ..Repo::default()
        };
        let (status, v) = get(
            Arc::new(repo),
            &format!("{ROOT}/queues?user_match={filter}&limit=1"),
            Some("reader"),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(v["next_after_ring_position"], "3");
    }
}

#[tokio::test]
async fn queue_page_and_dispatch_reject_invalid_queue_and_head_numbers() {
    let corruptions: &[fn(&mut UserQueueSummary)] = &[
        |q| q.ring_position = 0,
        |q| q.pending_count = u64::MAX,
        |q| q.deficit = u64::MAX,
        |q| q.weight = Weight::new(u32::MAX).unwrap(),
        |q| q.head.as_mut().unwrap().sequence = 0,
        |q| q.head.as_mut().unwrap().sequence = u64::MAX,
        |q| q.head.as_mut().unwrap().cost = JobCost::new(u32::MAX).unwrap(),
    ];
    for corrupt in corruptions {
        let mut q = queue();
        corrupt(&mut q);
        let repo = Arc::new(Repo {
            queues: vec![q],
            ..Repo::default()
        });
        for suffix in ["", "/user/dispatch"] {
            let (status, data) = get(
                repo.clone(),
                &format!("{ROOT}/queues{suffix}"),
                Some("reader"),
            )
            .await;
            assert_eq!(status, 500);
            assert_eq!(
                data,
                serde_json::json!({"error":{"code":"inconsistent_state"}})
            );
        }
    }
}
