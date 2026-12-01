use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
const ROOT: &str = "/v1/partitions/sample/tenant/provider";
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
            if token == "offline" {
                return Err(AuthorizationError::Unavailable);
            }
            if !["all", "checks", "queue-repair", "partition-repair"].contains(&token) {
                return Err(AuthorizationError::Unauthenticated);
            }
            let allowed = match token {
                "checks" => matches!(
                    target.operation,
                    ManagementOperation::CheckPartitionConsistency
                        | ManagementOperation::CheckQueueConsistency
                ),
                "queue-repair" => target.operation == ManagementOperation::RepairQueue,
                "partition-repair" => {
                    target.operation == ManagementOperation::RepairPartitionCounters
                }
                _ => true,
            };
            if !allowed
                || target.partition.provider.as_str() != "provider"
                || target
                    .effective_user
                    .as_ref()
                    .is_some_and(|u| u.as_str() != "user")
            {
                return Err(AuthorizationError::Forbidden);
            }
            assert_eq!(target.partition.namespace.as_str(), "sample");
            assert_eq!(target.partition.tenant.as_str(), "tenant");
            assert!(target.job_id.is_none());
            assert_eq!(
                target.effective_user.is_some(),
                matches!(
                    target.operation,
                    ManagementOperation::CheckQueueConsistency | ManagementOperation::RepairQueue
                )
            );
            Ok(ActorId::new("authenticated-operator").unwrap())
        })
    }
}
#[derive(Default)]
struct Repo {
    calls: Mutex<Vec<(String, u16)>>,
    error: Option<ReconciliationError>,
    repair: Option<QueueRepairOutcome>,
    partition_repair: Option<CounterRepairOutcome<PartitionCounterValues>>,
    missing: bool,
}
impl ReconciliationRepository for Repo {
    fn check_queue<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
        limit: ReconciliationLimit,
    ) -> ReconciliationFuture<'a> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(("check_queue".into(), limit.get()));
            if let Some(e) = self.error {
                return Err(e);
            }
            if self.missing {
                return Ok(None);
            }
            Ok(Some(QueueReconciliation {
                stored_pending: i64::MAX as u64,
                stored_head_sequence: Some(i64::MAX as u64),
                observed_pending: 2,
                observed_head_sequence: Some(1),
                complete: limit.get() >= 2,
            }))
        })
    }
}
impl PartitionReconciliationRepository for Repo {
    fn check_partition<'a>(
        &'a self,
        _: &'a PartitionKey,
        limit: ReconciliationLimit,
    ) -> PartitionReconciliationFuture<'a> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(("check_partition".into(), limit.get()));
            if let Some(e) = self.error {
                return Err(e);
            }
            if self.missing {
                return Ok(None);
            }
            Ok(Some(PartitionReconciliation {
                stored_pending: i64::MAX as u64,
                stored_in_flight: 1,
                stored_unstarted: 1,
                observed_pending: 2,
                observed_in_flight: 1,
                observed_unstarted: 1,
                complete: limit.get() >= 2,
            }))
        })
    }
}
impl QueueRepairRepository for Repo {
    fn repair_queue<'a>(&'a self, c: &'a QueueRepairCommand) -> QueueRepairFuture<'a> {
        Box::pin(async move {
            assert_eq!(c.actor.as_str(), "authenticated-operator");
            assert_eq!(c.reason.as_str(), "operator-request");
            assert_eq!(c.effective_user.as_str(), "user");
            self.calls
                .lock()
                .unwrap()
                .push(("repair_queue".into(), c.limit.get()));
            if let Some(e) = self.error {
                return Err(match e {
                    ReconciliationError::Unavailable => QueueRepairError::Unavailable,
                    _ => QueueRepairError::InconsistentState,
                });
            }
            Ok(self
                .repair
                .clone()
                .unwrap_or(QueueRepairOutcome::AlreadyCorrect))
        })
    }
}
impl PartitionCounterRepairRepository for Repo {
    fn repair_partition_counters<'a>(
        &'a self,
        c: &'a PartitionCounterRepairCommand,
    ) -> CounterRepairFuture<'a, PartitionCounterValues> {
        Box::pin(async move {
            assert_eq!(c.actor.as_str(), "authenticated-operator");
            assert_eq!(c.reason.as_str(), "operator-request");
            self.calls
                .lock()
                .unwrap()
                .push(("repair_partition".into(), c.limit.get()));
            if let Some(e) = self.error {
                return Err(match e {
                    ReconciliationError::Unavailable => CounterRepairError::Unavailable,
                    _ => CounterRepairError::InconsistentState,
                });
            }
            Ok(self
                .partition_repair
                .clone()
                .unwrap_or(CounterRepairOutcome::AlreadyCorrect))
        })
    }
}
fn app(r: Arc<Repo>, p: Arc<Policy>, repairs: bool) -> Router {
    if repairs {
        partition_reconciliation_router_with_repairs(
            p,
            r.clone(),
            ReconciliationRepairs {
                queue: r.clone(),
                partition: r,
            },
        )
    } else {
        partition_reconciliation_router(p, r)
    }
}
async fn send(
    app: &Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    ct: Option<&str>,
    body: String,
) -> (u16, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(format!("{ROOT}{path}"));
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    if let Some(t) = ct {
        req = req.header("content-type", t);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    assert_eq!(response.headers()["cache-control"], "no-store");
    if status == 401 {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let bytes = to_bytes(response.into_body(), 100000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
async fn get(app: &Router, path: &str) -> (u16, Value) {
    send(app, "GET", path, Some("all"), None, String::new()).await
}
async fn post(app: &Router, path: &str) -> (u16, Value) {
    send(
        app,
        "POST",
        path,
        Some("all"),
        Some("application/json"),
        json!({"limit":100,"reason":"operator-request"}).to_string(),
    )
    .await
}
#[tokio::test]
async fn exact_permissions_precede_queries_bodies_and_repository_calls() {
    let r = Arc::new(Repo::default());
    let p = Arc::new(Policy::default());
    let app = app(r.clone(), p.clone(), true);
    for (method, path) in [
        ("GET", "/reconciliation?limit=bad"),
        ("GET", "/queues/user/reconciliation?limit=bad"),
        ("POST", "/repair-counters"),
        ("POST", "/queues/user/repair"),
    ] {
        for (token, status) in [(None, 401), (Some("bad"), 401), (Some("offline"), 503)] {
            assert_eq!(
                send(&app, method, path, token, None, "x".repeat(5000))
                    .await
                    .0,
                status
            );
        }
    }
    for (path, token) in [
        ("/repair-counters", "checks"),
        ("/queues/user/repair", "checks"),
        ("/repair-counters", "queue-repair"),
        ("/queues/user/repair", "partition-repair"),
    ] {
        assert_eq!(
            send(&app, "POST", path, Some(token), None, "x".repeat(5000))
                .await
                .0,
            403
        );
    }
    assert!(r.calls.lock().unwrap().is_empty());
    assert_eq!(
        send(
            &app,
            "GET",
            "/queues/other/reconciliation",
            Some("all"),
            None,
            String::new()
        )
        .await
        .0,
        403
    );
    assert_eq!(post(&app, "/queues/user/repair").await.0, 200);
    assert_eq!(post(&app, "/repair-counters").await.0, 200);
    assert!(
        p.targets
            .lock()
            .unwrap()
            .iter()
            .any(|t| t.operation == ManagementOperation::RepairQueue)
    );
}
#[tokio::test]
async fn closed_bounded_inputs_never_supply_actor_scope_or_correction_values() {
    let r = Arc::new(Repo::default());
    let app = app(r.clone(), Arc::new(Policy::default()), true);
    for path in ["/reconciliation", "/queues/user/reconciliation"] {
        for query in [
            "limit=0",
            "limit=1001",
            "limit=65536",
            "limit=x",
            "limit=1&limit=2",
            "actor=spoof",
        ] {
            assert_eq!(get(&app, &format!("{path}?{query}")).await.0, 400);
        }
    }
    for path in ["/repair-counters", "/queues/user/repair"] {
        for b in [
            json!({"limit":0,"reason":"operator-request"}),
            json!({"limit":1001,"reason":"operator-request"}),
            json!({"limit":"1","reason":"operator-request"}),
            json!({"reason":"operator-request"}),
            json!({"limit":1}),
            json!({"limit":1,"reason":""}),
            json!({"limit":1,"reason":"\u{0}"}),
        ] {
            assert_eq!(
                send(
                    &app,
                    "POST",
                    path,
                    Some("all"),
                    Some("application/json"),
                    b.to_string()
                )
                .await
                .0,
                400
            );
        }
        for field in [
            "actor",
            "partition",
            "effective_user",
            "previous",
            "corrected",
            "pending",
            "head",
        ] {
            let mut b = json!({"limit":1,"reason":"operator-request"});
            b[field] = json!("spoof");
            assert_eq!(
                send(
                    &app,
                    "POST",
                    path,
                    Some("all"),
                    Some("application/json"),
                    b.to_string()
                )
                .await
                .0,
                400
            );
        }
        for (ct, b, status) in [
            (None, "{}".into(), 415),
            (Some("application/json"), "{".into(), 400),
            (Some("application/json"), "x".repeat(5000), 413),
            (
                Some("application/json"),
                "{\"limit\":1,\"limit\":2,\"reason\":\"operator-request\"}".into(),
                400,
            ),
        ] {
            assert_eq!(send(&app, "POST", path, Some("all"), ct, b).await.0, status);
        }
        assert_eq!(post(&app, &format!("{path}?limit=1")).await.0, 400);
    }
    assert!(r.calls.lock().unwrap().is_empty());
    assert_eq!(get(&app, "/reconciliation?limit=1000").await.0, 200);
    assert_eq!(post(&app, "/repair-counters").await.0, 200);
}
#[tokio::test]
async fn incomplete_matches_are_null_and_wide_stored_values_remain_strings() {
    let r = Arc::new(Repo::default());
    let app = app(r.clone(), Arc::new(Policy::default()), true);
    for path in ["/reconciliation", "/queues/user/reconciliation"] {
        let (s, v) = get(&app, &format!("{path}?limit=1")).await;
        assert_eq!(s, 200);
        assert_eq!(v["complete"], false);
        assert_eq!(v["observed_pending"], 2);
        assert_eq!(v["pending_matches"], Value::Null);
        assert_eq!(v["is_consistent"], false);
        assert_eq!(v["stored_pending"], i64::MAX.to_string());
        let (s, v) = get(&app, path).await;
        assert_eq!(s, 200);
        assert_eq!(v["complete"], true);
        assert_eq!(v["pending_matches"], false);
    }
    assert!(
        r.calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, limit)| *limit == 100)
    );
}
#[tokio::test]
async fn repair_outcomes_have_typed_before_after_or_explicit_null_noop() {
    let r = Repo {
        repair: Some(QueueRepairOutcome::Repaired {
            previous: QueueRepairValues {
                pending: 2,
                head: Some(2),
            },
            corrected: QueueRepairValues {
                pending: 1,
                head: Some(1),
            },
        }),
        partition_repair: Some(CounterRepairOutcome::Repaired {
            previous: PartitionCounterValues {
                pending: 2,
                in_flight: 1,
                unstarted: 1,
            },
            corrected: PartitionCounterValues {
                pending: 1,
                in_flight: 0,
                unstarted: 0,
            },
        }),
        ..Repo::default()
    };
    let app1 = app(Arc::new(r), Arc::new(Policy::default()), true);
    let (s, v) = post(&app1, "/queues/user/repair").await;
    assert_eq!(s, 200);
    assert_eq!(
        v,
        json!({"outcome":"repaired","previous":{"pending":"2","head":"2"},"corrected":{"pending":"1","head":"1"}})
    );
    let (s, v) = post(&app1, "/repair-counters").await;
    assert_eq!(s, 200);
    assert_eq!(
        v["corrected"],
        json!({"pending":"1","in_flight":"0","unstarted":"0"})
    );
    let app = app(Arc::new(Repo::default()), Arc::new(Policy::default()), true);
    for path in ["/repair-counters", "/queues/user/repair"] {
        assert_eq!(
            post(&app, path).await,
            (
                200,
                json!({"outcome":"already_correct","previous":null,"corrected":null})
            )
        );
    }
}
#[tokio::test]
async fn refusals_missing_scopes_and_errors_are_sanitized() {
    for (outcome, code, status) in [
        (QueueRepairOutcome::Incomplete, "incomplete", 409),
        (QueueRepairOutcome::ExceedsLimits, "exceeds_limits", 409),
        (QueueRepairOutcome::NotFound, "not_found", 404),
    ] {
        let partition_repair = Some(match outcome {
            QueueRepairOutcome::Incomplete => CounterRepairOutcome::Incomplete,
            QueueRepairOutcome::ExceedsLimits => CounterRepairOutcome::ExceedsLimits,
            _ => CounterRepairOutcome::NotFound,
        });
        let app = app(
            Arc::new(Repo {
                repair: Some(outcome),
                partition_repair,
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
            true,
        );
        for path in ["/repair-counters", "/queues/user/repair"] {
            assert_eq!(
                post(&app, path).await,
                (status, json!({"error":{"code":code}}))
            );
        }
    }
    let missing = app(
        Arc::new(Repo {
            missing: true,
            ..Repo::default()
        }),
        Arc::new(Policy::default()),
        true,
    );
    for path in ["/reconciliation", "/queues/user/reconciliation"] {
        assert_eq!(get(&missing, path).await.0, 404);
    }
    for (error, status, code) in [
        (ReconciliationError::Unavailable, 503, "unavailable"),
        (
            ReconciliationError::InconsistentState,
            500,
            "inconsistent_state",
        ),
    ] {
        let app = app(
            Arc::new(Repo {
                error: Some(error),
                ..Repo::default()
            }),
            Arc::new(Policy::default()),
            true,
        );
        for path in ["/reconciliation", "/queues/user/reconciliation"] {
            assert_eq!(
                get(&app, path).await,
                (status, json!({"error":{"code":code}}))
            );
        }
        for path in ["/repair-counters", "/queues/user/repair"] {
            assert_eq!(
                post(&app, path).await,
                (status, json!({"error":{"code":code}}))
            );
        }
    }
}
#[tokio::test]
async fn read_only_constructor_excludes_repairs_and_global_operations() {
    let app = app(
        Arc::new(Repo::default()),
        Arc::new(Policy::default()),
        false,
    );
    assert_eq!(post(&app, "/repair-counters").await.0, 404);
    assert_eq!(post(&app, "/queues/user/repair").await.0, 404);
    assert_eq!(get(&app, "/health").await.0, 404);
    assert_eq!(get(&app, "/reconciliation").await.0, 200);
}
