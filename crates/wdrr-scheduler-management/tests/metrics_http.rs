use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
struct Policy;
impl MetricsAuthorizer for Policy {
    fn authorize_metrics<'a>(&'a self, bearer: &'a str) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            match bearer {
                "metrics" => Ok(ActorId::new("metrics-actor").unwrap()),
                "offline" => Err(AuthorizationError::Unavailable),
                _ => Err(AuthorizationError::Forbidden),
            }
        })
    }
}
fn key(tenant: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("private_namespace").unwrap(),
        TenantId::new(tenant).unwrap(),
        ProviderId::new("private_provider").unwrap(),
    )
}
#[derive(Default)]
struct Repo {
    calls: AtomicUsize,
    partial: bool,
    empty: bool,
    bad_outbox: bool,
    bad_eligibility: bool,
    future_outbox: bool,
}
impl PartitionHealthInspectionRepository for Repo {
    fn partition_health<'a>(
        &'a self,
        p: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            match p.tenant.as_str() {
                "missing" => return Ok(None),
                "offline" => return Err(InspectionError::Unavailable),
                "corrupt" => return Err(InspectionError::InconsistentState),
                _ => {}
            }
            Ok(Some(PartitionHealth {
                partition: PartitionSummary {
                    display_alias: None,
                    key: p.clone(),
                    mode: PartitionMode::Draining,
                    user_rate_scope: UserRateScope::ProviderOnly,
                    pending_count: 9_007_199_254_740_993,
                    max_pending: 9_007_199_254_740_993,
                    max_user_pending: 2,
                    in_flight: 3,
                    max_in_flight: 2,
                    unstarted: 1,
                    max_unstarted: 1,
                    coordinator_fence: None,
                    coordinator_expires_at: None,
                },
                observed_at: UNIX_EPOCH + Duration::from_secs(100),
                coordinator_owner: None,
                coordinator_status: CoordinatorStatus::Unowned,
                provider_start_interval: Duration::from_micros(1000),
                provider_next_slot_at: None,
                provider_rate_version: 1,
                provider_concurrency_version: 1,
                unstarted_capacity_version: 1,
                dispatch_blockers: if p.tenant.as_str() == "missing-gates" {
                    vec![]
                } else {
                    vec![
                        PartitionDispatchBlock::ProviderConcurrency,
                        PartitionDispatchBlock::UnstartedCapacity,
                    ]
                },
            }))
        })
    }
}
impl PartitionEligibilityInspectionRepository for Repo {
    fn partition_eligibility<'a>(
        &'a self,
        _: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionEligibility>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            assert_eq!(limit.get(), 2);
            Ok(Some(PartitionEligibility {
                observed_at: UNIX_EPOCH + Duration::from_secs(110),
                sampled_count: if self.empty { 0 } else { 2 },
                complete: !self.partial,
                eligible_count: if self.empty { 0 } else { 1 },
                blockers: if self.empty {
                    vec![]
                } else {
                    vec![EligibilityBlockCount {
                        blocker: QueueDispatchBlock::QueueHeld,
                        count: if self.bad_eligibility { 2 } else { 1 },
                    }]
                },
                oldest_eligible_ready_at: (!self.empty)
                    .then_some(UNIX_EPOCH + Duration::from_secs(100)),
            }))
        })
    }
}
impl OutboxHealthInspectionRepository for Repo {
    fn backlog_health<'a>(
        &'a self,
        limit: OutboxHealthLimit,
    ) -> InspectionFuture<'a, OutboxBacklogHealth> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            assert_eq!(limit.get(), 2);
            Ok(OutboxBacklogHealth {
                observed_at: UNIX_EPOCH + Duration::from_secs(120),
                sampled_count: if self.empty { 0 } else { 2 },
                complete: !self.partial,
                oldest_created_at: (!self.empty).then_some(
                    UNIX_EPOCH + Duration::from_secs(if self.future_outbox { 180 } else { 60 }),
                ),
                ready_to_claim: u16::from(!self.empty && !self.future_outbox),
                not_yet_eligible: u16::from(!self.empty && self.future_outbox),
                claimed: if self.empty || self.bad_outbox { 0 } else { 1 },
                generation_exhausted: 0,
            })
        })
    }
}
fn settings(tenant: &str) -> MetricsSettings {
    MetricsSettings::new(
        vec![MetricsPartition {
            label: "primary".into(),
            partition: key(tenant),
        }],
        EligibilityLimit::new(2).unwrap(),
        OutboxHealthLimit::new(2).unwrap(),
    )
    .unwrap()
}
fn app(r: Arc<Repo>, tenant: &str) -> Router {
    let counters = Arc::new(RecoveryMetrics::default());
    counters.observe(RecoveryObservation::BatchCompleted {
        category: RecoveryCategory::Handoff,
        transitions: 3,
    });
    counters.observe(RecoveryObservation::BatchFailed {
        category: RecoveryCategory::Handoff,
    });
    operational_metrics_router(Arc::new(Policy), r, settings(tenant), counters)
}
async fn get(a: &Router, path: &str, token: &str) -> (u16, String, String) {
    let mut b = Request::builder().uri(path);
    if !token.is_empty() {
        b = b.header("authorization", format!("Bearer {token}"));
    }
    let r = a
        .clone()
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.headers()["cache-control"], "no-store");
    if r.status() == 401 {
        assert_eq!(r.headers()["www-authenticate"], "Bearer");
    }
    let status = r.status().as_u16();
    let content = r.headers()["content-type"].to_str().unwrap().to_owned();
    (
        status,
        content,
        String::from_utf8(to_bytes(r.into_body(), 100000).await.unwrap().to_vec()).unwrap(),
    )
}
fn samples(text: &str) -> BTreeMap<String, String> {
    assert!(text.ends_with('\n'));
    let mut types = BTreeMap::new();
    let mut helps = BTreeSet::new();
    let mut values = BTreeMap::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').unwrap();
            assert!(["gauge", "counter"].contains(&kind));
            assert!(types.insert(name.to_owned(), kind).is_none());
        } else if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, _) = rest.split_once(' ').unwrap();
            assert!(helps.insert(name.to_owned()));
        } else {
            let (name, value) = line.rsplit_once(' ').unwrap();
            let family = name.split('{').next().unwrap();
            assert!(types.contains_key(family));
            assert!(helps.contains(family));
            assert!(value.parse::<f64>().unwrap().is_finite());
            assert!(values.insert(name.to_owned(), value.to_owned()).is_none());
        }
    }
    values
}
#[tokio::test]
async fn global_access_and_closed_queries_precede_repositories() {
    let r = Arc::new(Repo::default());
    let a = app(r.clone(), "tenant");
    for (token, status) in [
        ("", 401),
        ("partition", 403),
        ("outbox", 403),
        ("offline", 503),
    ] {
        assert_eq!(get(&a, "/metrics?limit=bad", token).await.0, status);
    }
    assert_eq!(get(&a, "/metrics?limit=100", "metrics").await.0, 400);
    assert_eq!(r.calls.load(Ordering::Relaxed), 0);
}
#[tokio::test]
async fn low_cardinality_text_preserves_sample_meaning_and_local_counters() {
    let a = app(
        Arc::new(Repo {
            partial: true,
            ..Repo::default()
        }),
        "tenant",
    );
    let (s, c, b) = get(&a, "/metrics", "metrics").await;
    assert_eq!(s, 200);
    assert_eq!(c, "text/plain; version=0.0.4; charset=utf-8");
    let v = samples(&b);
    for secret in [
        "private_namespace",
        "private_provider",
        "tenant",
        "metrics-actor",
        "lease_token",
        "user_id",
        "job_id",
    ] {
        assert!(!b.contains(secret), "leaked {secret}");
    }
    assert_eq!(
        v["wdrr_partition_pending_jobs{target=\"primary\"}"],
        "9007199254740993"
    );
    assert_eq!(v["wdrr_partition_leased_jobs{target=\"primary\"}"], "3");
    assert_eq!(v["wdrr_partition_lease_limit{target=\"primary\"}"], "2");
    assert_eq!(
        v["wdrr_eligibility_sample_complete{target=\"primary\"}"],
        "0"
    );
    assert_eq!(
        v["wdrr_eligibility_oldest_ready_age_seconds{target=\"primary\"}"],
        "10"
    );
    assert_eq!(v["wdrr_outbox_sample_complete"], "0");
    assert_eq!(v["wdrr_outbox_oldest_age_seconds"], "60");
    assert_eq!(
        v["wdrr_recovery_observed_transitions_total{category=\"handoff\"}"],
        "3"
    );
    assert_eq!(
        v["wdrr_recovery_batches_total{category=\"handoff\",outcome=\"failed\"}"],
        "1"
    );
    assert_eq!(
        v.iter()
            .filter(|(n, _)| n.starts_with("wdrr_eligibility_blocked_queues"))
            .count(),
        12
    );
}
#[tokio::test]
async fn empty_age_is_omitted_and_errors_return_no_partial_metrics() {
    let a = app(
        Arc::new(Repo {
            empty: true,
            ..Repo::default()
        }),
        "tenant",
    );
    let (s, _, b) = get(&a, "/metrics", "metrics").await;
    assert_eq!(s, 200);
    let v = samples(&b);
    assert_eq!(v["wdrr_outbox_sample_complete"], "1");
    assert!(!v.contains_key("wdrr_outbox_oldest_age_seconds"));
    assert!(
        !v.keys()
            .any(|n| n.starts_with("wdrr_eligibility_oldest_ready_age_seconds"))
    );
    let future = app(
        Arc::new(Repo {
            future_outbox: true,
            ..Repo::default()
        }),
        "tenant",
    );
    let (status, _, body) = get(&future, "/metrics", "metrics").await;
    assert_eq!(status, 200);
    assert_eq!(samples(&body)["wdrr_outbox_oldest_age_seconds"], "0");
    assert_eq!(samples(&body)["wdrr_outbox_ready_deliveries"], "0");
    assert_eq!(
        samples(&body)["wdrr_outbox_not_yet_eligible_deliveries"],
        "1"
    );
    for (tenant, status) in [
        ("missing", 404),
        ("offline", 503),
        ("corrupt", 500),
        ("missing-gates", 500),
    ] {
        let (s, c, b) = get(
            &app(Arc::new(Repo::default()), tenant),
            "/metrics",
            "metrics",
        )
        .await;
        assert_eq!(s, status);
        assert!(c.starts_with("application/json"));
        assert!(!b.contains("wdrr_"));
    }
    for r in [
        Repo {
            bad_outbox: true,
            ..Repo::default()
        },
        Repo {
            bad_eligibility: true,
            ..Repo::default()
        },
    ] {
        let (s, c, b) = get(&app(Arc::new(r), "tenant"), "/metrics", "metrics").await;
        assert_eq!(s, 500);
        assert!(c.starts_with("application/json"));
        assert!(!b.contains("wdrr_"));
    }
}
#[test]
fn configuration_bounds_and_aliases_prevent_unbounded_or_injected_labels() {
    let build = |targets| {
        MetricsSettings::new(
            targets,
            EligibilityLimit::new(1).unwrap(),
            OutboxHealthLimit::new(1).unwrap(),
        )
    };
    for label in [
        "",
        "1bad",
        "bad\"injection",
        "with space",
        "user-id",
        "ü",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        assert_eq!(
            build(vec![MetricsPartition {
                label: label.into(),
                partition: key("tenant")
            }])
            .unwrap_err(),
            MetricsSettingsError::InvalidLabel
        );
    }
    assert_eq!(
        build(vec![
            MetricsPartition {
                label: "same".into(),
                partition: key("a")
            },
            MetricsPartition {
                label: "same".into(),
                partition: key("b")
            }
        ])
        .unwrap_err(),
        MetricsSettingsError::DuplicateTarget
    );
    assert_eq!(
        build(vec![
            MetricsPartition {
                label: "a".into(),
                partition: key("same")
            },
            MetricsPartition {
                label: "b".into(),
                partition: key("same")
            }
        ])
        .unwrap_err(),
        MetricsSettingsError::DuplicateTarget
    );
    assert!(
        build(
            (0..16)
                .map(|i| MetricsPartition {
                    label: format!("provider_{i}"),
                    partition: key(&format!("tenant-{i}"))
                })
                .collect()
        )
        .is_ok()
    );
    assert_eq!(
        build(
            (0..17)
                .map(|i| MetricsPartition {
                    label: format!("p{i}"),
                    partition: key(&i.to_string())
                })
                .collect()
        )
        .unwrap_err(),
        MetricsSettingsError::TooManyTargets
    );
}

#[tokio::test]
async fn multiple_fixed_targets_share_metadata_without_duplicate_samples() {
    let repo = Arc::new(Repo::default());
    let settings = MetricsSettings::new(
        vec![
            MetricsPartition {
                label: "primary".into(),
                partition: key("first"),
            },
            MetricsPartition {
                label: "secondary".into(),
                partition: key("second"),
            },
        ],
        EligibilityLimit::new(2).unwrap(),
        OutboxHealthLimit::new(2).unwrap(),
    )
    .unwrap();
    let router = operational_metrics_router(
        Arc::new(Policy),
        repo.clone(),
        settings,
        Arc::new(RecoveryMetrics::default()),
    );
    let (status, _, body) = get(&router, "/metrics", "metrics").await;
    assert_eq!(status, 200);
    let values = samples(&body);
    assert!(values.contains_key("wdrr_partition_pending_jobs{target=\"primary\"}"));
    assert!(values.contains_key("wdrr_partition_pending_jobs{target=\"secondary\"}"));
    assert_eq!(repo.calls.load(Ordering::Relaxed), 5);
}
