use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::Value;
use std::{
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
const ROOT: &str = "/v1/partitions/sample/tenant/provider/queues/user/jobs";
#[derive(Default)]
struct Policy {
    targets: Mutex<Vec<ManagementTarget>>,
}
impl ManagementAuthorizer for Policy {
    fn authorize<'a>(
        &'a self,
        token: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            self.targets.lock().unwrap().push(target.clone());
            if token == "auth-offline" {
                return Err(AuthorizationError::Unavailable);
            }
            if !["all-reader", "job-reader", "history-reader"].contains(&token) {
                return Err(AuthorizationError::Unauthenticated);
            }
            if target.partition.namespace.as_str() != "sample"
                || target.partition.tenant.as_str() != "tenant"
                || target.partition.provider.as_str() != "provider"
                || target
                    .effective_user
                    .as_ref()
                    .is_none_or(|u| u.as_str() != "user")
                || target
                    .job_id
                    .as_ref()
                    .is_none_or(|id| id.as_str() == "denied")
                || token == "job-reader" && target.operation != ManagementOperation::InspectJob
                || token == "history-reader"
                    && target.operation != ManagementOperation::InspectJobDeliveries
            {
                return Err(AuthorizationError::Forbidden);
            }
            Ok(ActorId::new("authenticated-reader").unwrap())
        })
    }
}
struct Repo {
    calls: AtomicUsize,
    state: StoredJobState,
    pages: Mutex<Vec<DeliveryInspectionPage>>,
}
impl Default for Repo {
    fn default() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            state: StoredJobState::Leased,
            pages: Mutex::new(vec![]),
        }
    }
}
impl ScopedJobInspectionRepository for Repo {
    fn scoped_job<'a>(
        &'a self,
        s: &'a JobInspectionScope,
    ) -> InspectionFuture<'a, Option<JobSummary>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match s.job_id.as_str() {
                "missing" => return Ok(None),
                "storage-offline" => return Err(InspectionError::Unavailable),
                "corrupt" => return Err(InspectionError::InconsistentState),
                _ => {}
            }
            let t = UNIX_EPOCH - Duration::from_micros(1);
            Ok(Some(JobSummary {
                id: if s.job_id.as_str() == "wrong-identity" {
                    JobId::new("other").unwrap()
                } else {
                    s.job_id.clone()
                },
                partition: s.partition.clone(),
                effective_user: s.effective_user.clone(),
                sequence: i64::MAX as u64,
                cost: JobCost::new(1).unwrap(),
                state: self.state,
                admitted_at: t,
                ready_at: t,
                expires_at: UNIX_EPOCH,
                attempt_count: 1,
                transition_version: if self.state == StoredJobState::Pending {
                    0
                } else {
                    i64::MAX as u64
                },
                cancellation_requested: true,
                is_queue_head: true,
                lease: (self.state == StoredJobState::Leased).then(|| JobLeaseSummary {
                    worker: WorkerId::new("worker").unwrap(),
                    expires_at: UNIX_EPOCH,
                    handoff_expires_at: UNIX_EPOCH,
                    max_expires_at: Some(UNIX_EPOCH),
                    attempt_started_at: Some(t),
                }),
            }))
        })
    }
    fn scoped_job_deliveries<'a>(
        &'a self,
        s: &'a JobInspectionScope,
        page: &'a DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Option<JobDeliverySnapshot>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.pages.lock().unwrap().push(page.clone());
            match s.job_id.as_str() {
                "missing" => return Ok(None),
                "storage-offline" => return Err(InspectionError::Unavailable),
                "corrupt" => return Err(InspectionError::InconsistentState),
                _ => {}
            }
            let rows: Vec<_> = [6, i64::MAX as u64]
                .into_iter()
                .filter(|v| *v > page.after.map(|v| v.get()).unwrap_or(0))
                .map(|v| DeliverySummary {
                    id: DeliveryId::new(format!("delivery-{v}")).unwrap(),
                    job_id: if s.job_id.as_str() == "wrong-identity" {
                        JobId::new("other").unwrap()
                    } else {
                        s.job_id.clone()
                    },
                    transition_version: TransitionVersion::new(v).unwrap(),
                    event_type: EventType::new("job.updated").unwrap(),
                    payload_version: NonZeroU16::new(65535).unwrap(),
                    body_size: i64::MAX as u64,
                    created_at: UNIX_EPOCH,
                    published_at: None,
                    claim_expires_at: None,
                    observed_at: UNIX_EPOCH,
                    publication_state: DeliveryPublicationState::Pending,
                })
                .collect();
            let next = if rows.len() > page.limit() as usize {
                rows.get(page.limit() as usize - 1)
                    .map(|r| r.transition_version)
            } else {
                None
            };
            if s.job_id.as_str() == "oversized" {
                return Ok(Some(JobDeliverySnapshot {
                    deliveries: rows,
                    next_after_transition_version: None,
                }));
            }
            let mut result = JobDeliverySnapshot {
                deliveries: rows.into_iter().take(page.limit() as usize).collect(),
                next_after_transition_version: next,
            };
            match s.job_id.as_str() {
                "reversed" => result.deliveries.reverse(),
                "repeat" => result.deliveries[0].transition_version = page.after.unwrap(),
                "wrong-next" => {
                    result.next_after_transition_version = Some(TransitionVersion::new(5).unwrap())
                }
                "short" => {
                    result.next_after_transition_version =
                        result.deliveries.last().map(|v| v.transition_version)
                }
                "duplicate" => result.deliveries[1].id = result.deliveries[0].id.clone(),
                _ => {}
            }
            Ok(Some(result))
        })
    }
}
struct PartitionReads;
impl PartitionHealthInspectionRepository for PartitionReads {
    fn partition_health<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>> {
        Box::pin(async { Ok(None) })
    }
}
impl ActiveQueueInspectionRepository for PartitionReads {
    fn active_queues<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a ActiveQueuePage,
    ) -> InspectionFuture<'a, Option<ActiveQueueSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
impl QueueDispatchInspectionRepository for PartitionReads {
    fn queue_dispatch<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<QueueDispatchSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
fn router(policy: Arc<Policy>, repo: Arc<Repo>) -> axum::Router {
    partition_inspection_router_with_jobs(policy, Arc::new(PartitionReads), repo)
}
async fn get(router: axum::Router, path: &str, token: Option<&str>) -> (StatusCode, Value) {
    let mut request = Request::builder().uri(path);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let response = router
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(response.headers()["cache-control"], "no-store");
    if status == 401 {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let bytes = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
#[tokio::test]
async fn permissions_bind_exact_partition_user_job_and_operation_before_storage() {
    let repo = Arc::new(Repo::default());
    let policy = Arc::new(Policy::default());
    let app = router(policy.clone(), repo.clone());
    for (path, token, status) in [
        (format!("{ROOT}/job"), None, 401),
        (format!("{ROOT}/job"), Some("unknown"), 401),
        (format!("{ROOT}/job"), Some("auth-offline"), 503),
        (format!("{ROOT}/denied"), Some("all-reader"), 403),
        (format!("{ROOT}/job/deliveries"), Some("job-reader"), 403),
        (format!("{ROOT}/job"), Some("history-reader"), 403),
        (
            format!("{ROOT}/job").replace("/sample/", "/other/"),
            Some("all-reader"),
            403,
        ),
        (
            format!("{ROOT}/job").replace("/tenant/", "/other/"),
            Some("all-reader"),
            403,
        ),
        (
            format!("{ROOT}/job").replace("/provider/", "/other/"),
            Some("all-reader"),
            403,
        ),
        (
            format!("{ROOT}/job").replace("/queues/user/", "/queues/other/"),
            Some("all-reader"),
            403,
        ),
    ] {
        assert_eq!(get(app.clone(), &path, token).await.0.as_u16(), status);
    }
    assert_eq!(repo.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        get(app, &format!("{ROOT}/job%2Fone"), Some("job-reader"))
            .await
            .0,
        200
    );
    let targets = policy.targets.lock().unwrap();
    let target = targets.last().unwrap();
    assert_eq!(target.job_id.as_ref().unwrap().as_str(), "job/one");
    assert_eq!(target.effective_user.as_ref().unwrap().as_str(), "user");
    assert_eq!(target.operation, ManagementOperation::InspectJob);
}
#[tokio::test]
async fn lifecycle_and_lease_views_preserve_versions_and_omit_execution_inputs() {
    for (state, name) in [
        (StoredJobState::Pending, "pending"),
        (StoredJobState::Leased, "leased"),
        (StoredJobState::RetryWait, "retry_wait"),
        (StoredJobState::Succeeded, "succeeded"),
        (StoredJobState::Failed, "failed"),
        (StoredJobState::Expired, "expired"),
        (StoredJobState::Cancelled, "cancelled"),
        (StoredJobState::Sidelined, "sidelined"),
    ] {
        let repo = Arc::new(Repo {
            state,
            ..Repo::default()
        });
        let (s, v) = get(
            router(Arc::new(Policy::default()), repo),
            &format!("{ROOT}/job"),
            Some("job-reader"),
        )
        .await;
        assert_eq!(s, 200);
        assert_eq!(v["state"], name);
        assert_eq!(v["sequence"], "9223372036854775807");
        assert_eq!(
            v["transition_version"],
            if state == StoredJobState::Pending {
                "0"
            } else {
                "9223372036854775807"
            }
        );
        assert_eq!(v["admitted_at"], "1969-12-31T23:59:59.999999Z");
        if state == StoredJobState::Leased {
            assert_eq!(v["lease"]["worker"], "worker");
        } else {
            assert_eq!(v["lease"], Value::Null);
        }
        for excluded in [
            "payload",
            "payload_reference",
            "original_user",
            "application_reference",
            "lease_token",
        ] {
            assert!(!v.to_string().contains(excluded));
        }
    }
}
#[tokio::test]
async fn delivery_queries_are_bounded_canonical_and_authorized_before_parsing() {
    let repo = Arc::new(Repo::default());
    let app = router(Arc::new(Policy::default()), repo.clone());
    for q in [
        "limit=0",
        "limit=101",
        "limit=1&limit=2",
        "after_transition_version=0",
        "after_transition_version=01",
        "after_transition_version=%2B1",
        "after_transition_version=9223372036854775808",
        "after_transition_version=1&after_transition_version=2",
        "job_id=other",
        "actor=spoofed",
    ] {
        assert_eq!(
            get(
                app.clone(),
                &format!("{ROOT}/job/deliveries?{q}"),
                Some("history-reader")
            )
            .await
            .0,
            400
        );
    }
    assert_eq!(
        get(
            app.clone(),
            &format!("{ROOT}/job?unexpected=true"),
            Some("job-reader")
        )
        .await
        .0,
        400
    );
    assert_eq!(
        get(
            app.clone(),
            &format!("{ROOT}/job/deliveries?limit=101"),
            None
        )
        .await
        .0,
        401
    );
    assert_eq!(repo.calls.load(Ordering::SeqCst), 0);
    let (s, v) = get(
        app.clone(),
        &format!("{ROOT}/job/deliveries?limit=1"),
        Some("history-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(v["next_after_transition_version"], "6");
    assert_eq!(v["deliveries"][0]["payload_version"], 65535);
    assert_eq!(v["deliveries"][0]["body_size"], "9223372036854775807");
    let (s, v) = get(
        app.clone(),
        &format!("{ROOT}/job/deliveries?limit=100&after_transition_version=6"),
        Some("history-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(
        v["deliveries"][0]["transition_version"],
        "9223372036854775807"
    );
    assert_eq!(v["next_after_transition_version"], Value::Null);
    let (s, v) = get(
        app.clone(),
        &format!("{ROOT}/job/deliveries?after_transition_version=9223372036854775807"),
        Some("history-reader"),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(v["deliveries"], serde_json::json!([]));
    assert_eq!(repo.pages.lock().unwrap().last().unwrap().limit(), 50);
}
#[tokio::test]
async fn errors_and_inconsistent_adapter_identity_are_sanitized() {
    for (id, status, code) in [
        ("missing", 404, "not_found"),
        ("storage-offline", 503, "unavailable"),
        ("corrupt", 500, "inconsistent_state"),
        ("wrong-identity", 500, "inconsistent_state"),
    ] {
        for suffix in ["", "/deliveries"] {
            let (s, v) = get(
                router(Arc::new(Policy::default()), Arc::new(Repo::default())),
                &format!("{ROOT}/{id}{suffix}"),
                Some("all-reader"),
            )
            .await;
            assert_eq!(s.as_u16(), status);
            assert_eq!(v, serde_json::json!({"error":{"code":code}}));
        }
    }
    let old = partition_inspection_router(Arc::new(Policy::default()), Arc::new(PartitionReads));
    assert_eq!(
        get(old, &format!("{ROOT}/job"), Some("all-reader")).await.0,
        404
    );
}

#[tokio::test]
async fn delivery_pages_must_be_bounded_and_advance_the_requested_cursor() {
    let app = router(Arc::new(Policy::default()), Arc::new(Repo::default()));
    for (id, query) in [
        ("oversized", "limit=1"),
        ("reversed", "limit=2"),
        ("repeat", "after_transition_version=6"),
        ("wrong-next", "limit=1"),
        ("short", "limit=3"),
        ("duplicate", "limit=2"),
    ] {
        let (status, v) = get(
            app.clone(),
            &format!("{ROOT}/{id}/deliveries?{query}"),
            Some("all-reader"),
        )
        .await;
        assert_eq!(status, 500, "{id}");
        assert_eq!(
            v,
            serde_json::json!({"error":{"code":"inconsistent_state"}})
        );
    }
}
