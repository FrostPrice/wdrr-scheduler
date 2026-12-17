use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;

const BASE: &str = "/v1/user-rates/namespaces/sample";
const BODY: &str = r#"{"start_interval_us":"2000","reason":"maintenance"}"#;
#[derive(Default)]
struct Policy {
    seen: Mutex<Vec<UserRateTarget>>,
}
impl UserRateAuthorizer for Policy {
    fn authorize_user_rate<'a>(
        &'a self,
        token: &'a str,
        target: &'a UserRateTarget,
    ) -> AuthorizationFuture<'a> {
        Box::pin(async move {
            self.seen.lock().unwrap().push(target.clone());
            match token {
                "invalid" => return Err(AuthorizationError::Unauthenticated),
                "offline" => return Err(AuthorizationError::Unavailable),
                "all" => {}
                "reader" if target.operation == UserRateOperation::InspectUserRate => {}
                "writer" if target.operation == UserRateOperation::SetUserRate => {}
                _ => return Err(AuthorizationError::Forbidden),
            }
            Ok(ActorId::new("authenticated-operator").unwrap())
        })
    }
}
struct Repo {
    read: Result<Option<UserRateSnapshot>, InspectionError>,
    write: Result<UserRateOutcome, UserRateError>,
    calls: AtomicUsize,
    keys: Mutex<Vec<UserRateKey>>,
}
impl UserRateInspectionRepository for Repo {
    fn user_rate<'a>(
        &'a self,
        key: &'a UserRateKey,
    ) -> InspectionFuture<'a, Option<UserRateSnapshot>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.keys.lock().unwrap().push(key.clone());
            self.read.clone()
        })
    }
}
impl UserRateRepository for Repo {
    fn set_user_rate<'a>(&'a self, c: &'a UserRateCommand) -> UserRateFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.keys.lock().unwrap().push(c.key.clone());
            assert_eq!(c.actor.as_str(), "authenticated-operator");
            assert_eq!(c.reason.as_str(), "maintenance");
            assert_eq!(c.rate.start_interval(), Duration::from_micros(2000));
            self.write.clone()
        })
    }
}
fn policy_snapshot() -> UserRateSnapshot {
    UserRateSnapshot {
        rate: UserRateLimit::new(Duration::from_micros(2000)).unwrap(),
        version: 9007199254740993,
        last_authorized_start_at: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        next_slot_at: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(2)),
    }
}
fn repo() -> Repo {
    Repo {
        read: Ok(Some(policy_snapshot())),
        write: Ok(UserRateOutcome::Changed(policy_snapshot())),
        calls: AtomicUsize::new(0),
        keys: Mutex::default(),
    }
}
fn app(p: Arc<Policy>, r: Arc<Repo>) -> Router {
    user_rate_management_router(p, r.clone(), r)
}
async fn request(
    app: Router,
    method: &str,
    suffix: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    body: &str,
) -> (u16, Value) {
    let mut b = Request::builder()
        .method(method)
        .uri(format!("{BASE}{suffix}"));
    if let Some(t) = token {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    if let Some(t) = content_type {
        b = b.header("content-type", t);
    }
    let response = app
        .oneshot(b.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status().as_u16();
    if status == 401 {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
#[tokio::test]
async fn all_scopes_authorize_and_forward_exact_keys_and_authenticated_actor() {
    let p = Arc::new(Policy::default());
    let r = Arc::new(repo());
    let routes = [
        "/users/user",
        "/tenants/tenant/users/user",
        "/tenants/tenant/providers/provider/users/user",
    ];
    let partition = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    let user = EffectiveUserId::new("user").unwrap();
    for (route, scope) in routes.into_iter().zip([
        UserRateScope::NamespaceGlobal,
        UserRateScope::TenantGlobal,
        UserRateScope::ProviderOnly,
    ]) {
        let (status, body) = request(
            app(p.clone(), r.clone()),
            "GET",
            route,
            Some("reader"),
            None,
            "",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["version"], "9007199254740993");
        assert_eq!(body["start_interval_us"], "2000");
        let (status, body) = request(
            app(p.clone(), r.clone()),
            "PUT",
            route,
            Some("writer"),
            Some("application/json"),
            BODY,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["outcome"], "changed");
        assert_eq!(
            r.keys.lock().unwrap().last(),
            Some(&scope.key(&partition, &user))
        );
        let seen = p.seen.lock().unwrap();
        let last = seen.last().unwrap();
        assert_eq!(last.key, scope.key(&partition, &user));
        assert_eq!(last.operation, UserRateOperation::SetUserRate);
    }
    assert_eq!(r.calls.load(Ordering::SeqCst), 6);
}
#[tokio::test]
async fn denied_operations_never_parse_bodies_or_call_storage() {
    let p = Arc::new(Policy::default());
    let r = Arc::new(repo());
    for suffix in [
        "/users/user",
        "/tenants/tenant/users/user",
        "/tenants/tenant/providers/provider/users/user",
    ] {
        for (token, expected) in [
            (None, 401),
            (Some("invalid"), 401),
            (Some("offline"), 503),
            (Some("reader"), 403),
            (Some("partition"), 403),
            (Some("global"), 403),
        ] {
            let (status, _) = request(
                app(p.clone(), r.clone()),
                "PUT",
                suffix,
                token,
                None,
                &"x".repeat(5000),
            )
            .await;
            assert_eq!(status, expected);
        }
        assert_eq!(
            request(
                app(p.clone(), r.clone()),
                "GET",
                suffix,
                Some("writer"),
                None,
                ""
            )
            .await
            .0,
            403
        );
    }
    assert_eq!(r.calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn authorized_mutations_reject_unknown_fields_invalid_intervals_and_media() {
    let p = Arc::new(Policy::default());
    let r = Arc::new(repo());
    let a = app(p, r.clone());
    for value in ["0", "01", "-1", "1.5", "9223372036854775808", ""] {
        let body = json!({"start_interval_us":value,"reason":"maintenance"}).to_string();
        assert_eq!(
            request(
                a.clone(),
                "PUT",
                "/users/user",
                Some("all"),
                Some("application/json"),
                &body
            )
            .await
            .0,
            400
        );
    }
    for body in [
        r#"["2000","maintenance"]"#,
        "null",
        "true",
        "42",
        r#"{"start_interval_us":"2000","reason":"one","reason":"two"}"#,
        r#"{"start_interval_us":"2000","reason":"maintenance","actor":"spoof"}"#,
        r#"{"start_interval_us":2000,"reason":"maintenance"}"#,
        r#"{"start_interval_us":"2000","reason":""}"#,
        r#"{"reason":"maintenance"}"#,
        "{",
        r#"{"start_interval_us":"2000","reason":"maintenance","key":"other"}"#,
    ] {
        assert_eq!(
            request(
                a.clone(),
                "PUT",
                "/users/user",
                Some("all"),
                Some("application/json"),
                body
            )
            .await
            .0,
            400
        );
    }
    assert_eq!(
        request(a.clone(), "PUT", "/users/user", Some("all"), None, BODY)
            .await
            .0,
        415
    );
    assert_eq!(
        request(
            a.clone(),
            "PUT",
            "/users/user",
            Some("all"),
            Some("application/json"),
            &"x".repeat(5000)
        )
        .await
        .0,
        413
    );
    assert_eq!(
        request(a, "GET", "/users/%00", Some("all"), None, "")
            .await
            .0,
        400
    );
    assert_eq!(r.calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn missing_errors_noop_and_invalid_adapter_snapshots_use_sanitized_responses() {
    for (result, status, code) in [
        (Ok(UserRateOutcome::NotFound), 404, "not_found"),
        (Err(UserRateError::InvalidInterval), 400, "invalid_request"),
        (
            Err(UserRateError::VersionExhausted),
            409,
            "version_exhausted",
        ),
        (
            Err(UserRateError::InconsistentState),
            500,
            "inconsistent_state",
        ),
        (Err(UserRateError::Unavailable), 503, "unavailable"),
    ] {
        let mut r = repo();
        r.write = result;
        let (actual, b) = request(
            app(Arc::default(), Arc::new(r)),
            "PUT",
            "/users/user",
            Some("all"),
            Some("application/json"),
            BODY,
        )
        .await;
        assert_eq!(actual, status);
        assert_eq!(b["error"]["code"], code);
    }
    for (result, status) in [
        (Ok(None), 404),
        (Err(InspectionError::Unavailable), 503),
        (Err(InspectionError::InconsistentState), 500),
    ] {
        let mut r = repo();
        r.read = result;
        assert_eq!(
            request(
                app(Arc::default(), Arc::new(r)),
                "GET",
                "/users/user",
                Some("all"),
                None,
                ""
            )
            .await
            .0,
            status
        );
    }
    let mut r = repo();
    r.write = Ok(UserRateOutcome::AlreadyInRequestedState(policy_snapshot()));
    assert_eq!(
        request(
            app(Arc::default(), Arc::new(r)),
            "PUT",
            "/users/user",
            Some("all"),
            Some("application/json"),
            BODY
        )
        .await
        .1["outcome"],
        "already_in_requested_state"
    );
    for version in [0, u64::MAX] {
        let mut r = repo();
        let mut bad = policy_snapshot();
        bad.version = version;
        r.read = Ok(Some(bad));
        assert_eq!(
            request(
                app(Arc::default(), Arc::new(r)),
                "GET",
                "/users/user",
                Some("all"),
                None,
                ""
            )
            .await
            .0,
            500
        );
    }
}
#[tokio::test]
async fn read_only_router_excludes_put_and_encoded_segments_keep_exact_identity() {
    let p = Arc::new(Policy::default());
    let r = Arc::new(repo());
    let a = user_rate_inspection_router(p.clone(), r.clone());
    assert_eq!(
        request(
            a.clone(),
            "PUT",
            "/users/user",
            Some("all"),
            Some("application/json"),
            BODY
        )
        .await
        .0,
        405
    );
    assert_eq!(
        request(a.clone(), "GET", "/users/bad%2", Some("all"), None, "")
            .await
            .0,
        400
    );
    assert!(p.seen.lock().unwrap().is_empty());
    assert_eq!(
        request(a, "GET", "/users/user%2Fother", Some("all"), None, "")
            .await
            .0,
        200
    );
    let keys = r.keys.lock().unwrap();
    let UserRateKey::Namespace { user, .. } = &keys[0] else {
        panic!("namespace target required");
    };
    assert_eq!(user.as_str(), "user/other");
}

#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn postgres_http_updates_repeat_and_audit_only_the_authenticated_exact_shared_target()
-> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_postgres::{PostgresUserRateRepository, migrate_postgres};
    let f = postgres::PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope,namespace,tenant,provider,effective_user,start_interval_us) VALUES ('namespace','sample','','','user',1000000), ('tenant','sample','tenant','','user',1000000), ('provider','sample','tenant','provider','user',1000000), ('namespace','sample','','','other',1000000)").execute(&f.pool).await?;
    sqlx::query(
        "UPDATE scheduler_user_rates SET start_interval_us=1000, last_start_at='2020-01-01T00:00:00Z', \
                 next_allowed_at='2020-01-01T00:00:00.001Z' WHERE effective_user='user'",
    )
    .execute(&f.pool)
    .await?;
    let r = Arc::new(PostgresUserRateRepository::new(f.pool.clone()));
    let a = user_rate_management_router(Arc::new(Policy::default()), r.clone(), r);
    for suffix in [
        "/users/user",
        "/tenants/tenant/users/user",
        "/tenants/tenant/providers/provider/users/user",
    ] {
        let (status, b) = request(a.clone(), "GET", suffix, Some("reader"), None, "").await;
        assert_eq!(status, 200);
        assert_eq!(b["version"], "1");
        assert_eq!(b["last_authorized_start_at"], "2020-01-01T00:00:00Z");
        let (status, b) = request(
            a.clone(),
            "PUT",
            suffix,
            Some("writer"),
            Some("application/json"),
            BODY,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(b["outcome"], "changed");
        assert_eq!(b["policy"]["version"], "2");
        assert_eq!(
            b["policy"]["last_authorized_start_at"],
            "2020-01-01T00:00:00Z"
        );
        let before: String = sqlx::query_scalar("SELECT jsonb_build_object('rates',(SELECT jsonb_agg(r ORDER BY scope,effective_user) FROM scheduler_user_rates r),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a))::text").fetch_one(&f.pool).await?;
        assert_eq!(
            request(
                a.clone(),
                "PUT",
                suffix,
                Some("writer"),
                Some("application/json"),
                BODY
            )
            .await
            .1["outcome"],
            "already_in_requested_state"
        );
        assert_eq!(
            request(
                a.clone(),
                "PUT",
                suffix,
                Some("reader"),
                None,
                &"x".repeat(5000)
            )
            .await
            .0,
            403
        );
        assert_eq!(
            request(
                a.clone(),
                "PUT",
                suffix,
                Some("writer"),
                Some("application/json"),
                r#"{"start_interval_us":"3000","reason":"maintenance","actor":"spoof"}"#
            )
            .await
            .0,
            400
        );
        assert_eq!(sqlx::query_scalar::<_, String>("SELECT jsonb_build_object('rates',(SELECT jsonb_agg(r ORDER BY scope,effective_user) FROM scheduler_user_rates r),'audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a))::text").fetch_one(&f.pool).await?,before);
    }
    let audited_anchors: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='user-rate-changed' \
         AND reason='maintenance' AND user_rate_last_start_at='2020-01-01T00:00:00Z' \
         AND previous_user_interval_us=1000 AND corrected_user_interval_us=2000",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(audited_anchors, 3);
    type AuditRow = (
        String,
        Option<String>,
        Option<String>,
        String,
        String,
        i64,
        i64,
    );
    let audit: Vec<AuditRow> = sqlx::query_as("SELECT user_rate_scope,tenant,provider,effective_user,actor,previous_user_rate_version,corrected_user_rate_version FROM scheduler_audit ORDER BY audit_id").fetch_all(&f.pool).await?;
    assert_eq!(
        audit,
        vec![
            (
                "namespace".into(),
                None,
                None,
                "user".into(),
                "authenticated-operator".into(),
                1,
                2
            ),
            (
                "tenant".into(),
                Some("tenant".into()),
                None,
                "user".into(),
                "authenticated-operator".into(),
                1,
                2
            ),
            (
                "provider".into(),
                Some("tenant".into()),
                Some("provider".into()),
                "user".into(),
                "authenticated-operator".into(),
                1,
                2
            ),
        ]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT start_interval_us FROM scheduler_user_rates WHERE effective_user='other'"
        )
        .fetch_one(&f.pool)
        .await?,
        1000000
    );
    assert_eq!(
        request(a.clone(), "GET", "/users/absent", Some("reader"), None, "")
            .await
            .0,
        404
    );
    assert_eq!(
        request(
            a,
            "PUT",
            "/users/absent",
            Some("writer"),
            Some("application/json"),
            BODY
        )
        .await
        .0,
        404
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_user_rates")
            .fetch_one(&f.pool)
            .await?,
        4
    );
    Ok(())
}

#[tokio::test]
async fn unsupported_queries_fail_after_authorization_before_body_or_storage() {
    let p = Arc::new(Policy::default());
    let r = Arc::new(repo());
    let router = app(p.clone(), r.clone());
    for path in [
        "/users/user",
        "/tenants/tenant/users/user",
        "/tenants/tenant/providers/provider/users/user",
    ] {
        let path = format!("{path}?dry_run=true");
        for (method, token, content, expected) in [
            ("PUT", "reader", Some("application/json"), 403),
            ("PUT", "writer", Some("application/json"), 400),
            ("PUT", "writer", None, 400),
            ("GET", "reader", None, 400),
            ("GET", "writer", None, 403),
        ] {
            let (status, _) =
                request(router.clone(), method, &path, Some(token), content, BODY).await;
            assert_eq!(status, expected);
        }
    }
    assert_eq!(p.seen.lock().unwrap().len(), 15);
    assert_eq!(r.calls.load(Ordering::SeqCst), 0);
}
