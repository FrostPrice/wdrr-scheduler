use crate::dto::ApiErrorCode as Code;
use crate::parameters::JobPath;
use crate::{
    ManagementOperation,
    controls::body,
    dto,
    error::ApiError,
    router::{ApiState, AuthorizedPartition, positive_integer},
    views::timestamp,
};
use axum::{
    Extension, Json,
    extract::{Request, State},
};
use utoipa_axum::{
    router::{OpenApiRouter, UtoipaMethodRouterExt},
    routes,
};

use wdrr_scheduler_core::*;

pub(crate) fn routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new().routes(routes!(wake).layer(Extension(ManagementOperation::WakeRetry)))
}
#[utoipa::path(
    post, path = "/v1/partitions/{namespace}/{tenant}/{provider}/queues/{effective_user}/jobs/{job_id}/retry-wake", operation_id = "wakeRetry",
    tag = "Partitions", summary = "Make one inspected retry head due with authenticated audit",
    description = "Optional job-controls constructor only. Requires exact target WakeRetry permission before body parsing. Scope and observed lifecycle version are revalidated under normal writer locks. Preserves FIFO, execution gates, counters, rates, and outbox; does not revive terminal jobs or authorize execution.",
    params(JobPath),
    request_body(content = dto::RetryWakeRequest, description = "Closed JSON object, maximum 4096 bytes. Authorization precedes parsing.", example = json!(dto::RetryWakeRequest { expected_transition_version: "1".into(),reason: "provider-recovered".into() })),
    responses(
        (status = 200, description = "Retry readiness changed atomically with audit, or the same retry was already due with no new audit.", body = dto::RetryWakeResult),
        (status = 400, description = "Invalid request.", body = dto::ErrorResponse),
        (status = 401, description = "Missing or invalid Bearer credential.", body = dto::ErrorResponse),
        (status = 403, description = "Operation or target denied.", body = dto::ErrorResponse),
        (status = 404, description = "Resource not found in the authorized scope.", body = dto::ErrorResponse),
        (status = 500, description = "Inconsistent stored state.", body = dto::ErrorResponse),
        (status = 503, description = "Authorization or repository unavailable.", body = dto::ErrorResponse),
        (status = 409, description = "Current policy or mode refuses the requested setting.", body = dto::ErrorResponse),
        (status = 413, description = "Body exceeds 4096 bytes.", body = dto::ErrorResponse),
        (status = 415, description = "Content type must be JSON.", body = dto::ErrorResponse),
    )
)]
async fn wake(
    auth: AuthorizedPartition,
    State(state): State<ApiState>,
    request: Request,
) -> Result<Json<dto::RetryWakeResult>, ApiError> {
    let b: dto::RetryWakeRequest = body(request, &state).await?;
    let command = ScopedRetryWakeCommand {
        scope: JobInspectionScope {
            partition: auth.target.partition,
            effective_user: auth
                .target
                .effective_user
                .ok_or_else(ApiError::inconsistent)?,
            job_id: auth.target.job_id.ok_or_else(ApiError::inconsistent)?,
        },
        expected_transition_version: TransitionVersion::new(positive_integer(
            &b.expected_transition_version,
        )?)
        .map_err(|_| ApiError::invalid())?,
        actor: auth.actor,
        reason: ErrorCode::new(b.reason).map_err(|_| ApiError::invalid())?,
    };
    let result = state
        .retry_wake
        .as_ref()
        .ok_or_else(ApiError::inconsistent)?
        .wake_scoped_retry(&command)
        .await
        .map_err(|e| match e {
            RetryWakeError::InconsistentState => ApiError::inconsistent(),
            RetryWakeError::Unavailable => ApiError::unavailable(),
        })?;
    let response = match result {
        RetryWakeOutcome::Woken {
            previous_ready_at,
            ready_at,
        } => dto::RetryWakeResult {
            outcome: dto::RetryWakeState::Woken,
            previous_ready_at: Some(timestamp(previous_ready_at)?),
            ready_at: timestamp(ready_at)?,
        },
        RetryWakeOutcome::AlreadyReady { ready_at } => dto::RetryWakeResult {
            outcome: dto::RetryWakeState::AlreadyReady,
            previous_ready_at: None,
            ready_at: timestamp(ready_at)?,
        },
        RetryWakeOutcome::NotFound => return Err(ApiError::missing()),
        RetryWakeOutcome::StaleVersion { current } => {
            return Err(ApiError::conflict(Code::StaleTransitionVersion)
                .details(dto::ErrorDetails::current_version(current)));
        }
        RetryWakeOutcome::NotRetryWait => return Err(ApiError::conflict(Code::NotRetryWait)),
        RetryWakeOutcome::NotQueueHead => return Err(ApiError::conflict(Code::NotQueueHead)),
        RetryWakeOutcome::CancellationRequested => {
            return Err(ApiError::conflict(Code::CancellationRequested));
        }
        RetryWakeOutcome::BusinessDeadlineElapsed => {
            return Err(ApiError::conflict(Code::BusinessDeadlineElapsed));
        }
    };
    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AuthorizationError, AuthorizationFuture, ManagementAuthorizer, ManagementTarget,
        router::finish,
    };
    use axum::Router;
    use axum::{
        body::{Body, to_bytes},
        extract::DefaultBodyLimit,
        http::Request as HttpRequest,
    };
    use serde_json::{Value, json};
    use std::{
        sync::{Arc, Mutex},
        time::{Duration, UNIX_EPOCH},
    };
    use tower::ServiceExt;
    const PATH: &str = "/v1/partitions/sample/tenant/provider/queues/user/jobs/job/retry-wake";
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
                if token != "operator" && token != "reader" {
                    return Err(AuthorizationError::Unauthenticated);
                }
                if token == "reader"
                    || target.operation != ManagementOperation::WakeRetry
                    || target.partition.namespace.as_str() != "sample"
                    || target.partition.tenant.as_str() != "tenant"
                    || target.partition.provider.as_str() != "provider"
                    || target
                        .effective_user
                        .as_ref()
                        .is_none_or(|u| u.as_str() != "user")
                    || target.job_id.as_ref().is_none_or(|j| j.as_str() != "job")
                {
                    return Err(AuthorizationError::Forbidden);
                }
                Ok(ActorId::new("authenticated-operator").unwrap())
            })
        }
    }
    type Call = (JobInspectionScope, ActorId, String, u64);
    struct Repository {
        outcome: Result<RetryWakeOutcome, RetryWakeError>,
        calls: Mutex<Vec<Call>>,
    }
    impl Repository {
        fn new(outcome: Result<RetryWakeOutcome, RetryWakeError>) -> Self {
            Self {
                outcome,
                calls: Mutex::new(vec![]),
            }
        }
    }
    impl ScopedRetryWakeRepository for Repository {
        fn wake_scoped_retry<'a>(&'a self, c: &'a ScopedRetryWakeCommand) -> RetryWakeFuture<'a> {
            Box::pin(async move {
                self.calls.lock().unwrap().push((
                    c.scope.clone(),
                    c.actor.clone(),
                    c.reason.as_str().to_owned(),
                    c.expected_transition_version.get(),
                ));
                self.outcome
            })
        }
    }
    impl PartitionHealthInspectionRepository for Repository {
        fn partition_health<'a>(
            &'a self,
            _: &'a PartitionKey,
        ) -> InspectionFuture<'a, Option<PartitionHealth>> {
            unreachable!("retry wake must not pre-read partition metadata")
        }
    }
    impl ActiveQueueInspectionRepository for Repository {
        fn active_queues<'a>(
            &'a self,
            _: &'a PartitionKey,
            _: &'a ActiveQueuePage,
        ) -> InspectionFuture<'a, Option<ActiveQueueSnapshot>> {
            unreachable!("retry wake must not read queue pages")
        }
    }
    impl QueueDispatchInspectionRepository for Repository {
        fn queue_dispatch<'a>(
            &'a self,
            _: &'a PartitionKey,
            _: &'a EffectiveUserId,
        ) -> InspectionFuture<'a, Option<QueueDispatchSnapshot>> {
            unreachable!("retry wake must not use a diagnostic snapshot as authority")
        }
    }
    fn app(repo: Arc<Repository>, policy: Arc<Policy>) -> Router {
        finish(
            routes().layer(DefaultBodyLimit::max(4096)),
            ApiState {
                authorizer: policy,
                inspection: repo.clone(),
                controls: None,
                jobs: None,
                retry_wake: Some(repo),
                lifecycle: None,
            },
        )
    }
    fn valid() -> Value {
        json!({"expected_transition_version":"42","reason":"provider-recovered"})
    }
    async fn send(
        app: Router,
        path: &str,
        token: Option<&str>,
        content_type: Option<&str>,
        body: String,
    ) -> (u16, Value) {
        let mut req = HttpRequest::builder().method("POST").uri(path);
        if let Some(token) = token {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        let response = app
            .oneshot(req.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = response.status().as_u16();
        assert_eq!(response.headers()["cache-control"], "no-store");
        if status == 401 {
            assert_eq!(response.headers()["www-authenticate"], "Bearer");
        }
        let bytes = to_bytes(response.into_body(), 100_000).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }
    async fn post(app: Router, body: Value) -> (u16, Value) {
        send(
            app,
            PATH,
            Some("operator"),
            Some("application/json"),
            body.to_string(),
        )
        .await
    }
    #[tokio::test]
    async fn permission_binds_exact_job_and_precedes_body_and_repository() {
        let repo = Arc::new(Repository::new(Ok(RetryWakeOutcome::NotFound)));
        let policy = Arc::new(Policy::default());
        let app = app(repo.clone(), policy.clone());
        for (path, token, status) in [
            (PATH.to_owned(), None, 401),
            (PATH.to_owned(), Some("unknown"), 401),
            (PATH.to_owned(), Some("reader"), 403),
            (PATH.to_owned(), Some("auth-offline"), 503),
            (PATH.replace("/sample/", "/other/"), Some("operator"), 403),
            (PATH.replace("/tenant/", "/other/"), Some("operator"), 403),
            (PATH.replace("/provider/", "/other/"), Some("operator"), 403),
            (
                PATH.replace("/queues/user/", "/queues/other/"),
                Some("operator"),
                403,
            ),
            (
                PATH.replace("/jobs/job/", "/jobs/other/"),
                Some("operator"),
                403,
            ),
        ] {
            assert_eq!(
                send(app.clone(), &path, token, None, "x".repeat(5000))
                    .await
                    .0,
                status
            );
        }
        assert!(repo.calls.lock().unwrap().is_empty());
        assert!(
            policy
                .targets
                .lock()
                .unwrap()
                .iter()
                .all(|t| t.operation == ManagementOperation::WakeRetry)
        );
    }
    #[tokio::test]
    async fn body_is_closed_bounded_and_uses_the_observed_positive_version() {
        let repo = Arc::new(Repository::new(Ok(RetryWakeOutcome::AlreadyReady {
            ready_at: UNIX_EPOCH,
        })));
        let app = app(repo.clone(), Arc::new(Policy::default()));
        for version in ["0", "01", "+1", " 1", "1 ", "9223372036854775808", ""] {
            let mut b = valid();
            b["expected_transition_version"] = json!(version);
            assert_eq!(post(app.clone(), b).await.0, 400);
        }
        for field in ["actor", "job_id", "effective_user", "partition"] {
            let mut b = valid();
            b[field] = json!("spoofed");
            assert_eq!(post(app.clone(), b).await.0, 400);
        }
        for b in [
            json!({"expected_transition_version":1,"reason":"test"}),
            json!({"expected_transition_version":"1"}),
            json!({"expected_transition_version":"1","reason":""}),
            json!({"expected_transition_version":"1","reason":"\u{0}"}),
        ] {
            assert_eq!(post(app.clone(), b).await.0, 400);
        }
        for (ct,body,status) in [(Some("application/json"),"{broken".to_owned(),400),(Some("application/json"),"{\"expected_transition_version\":\"1\",\"expected_transition_version\":\"2\",\"reason\":\"test\"}".to_owned(),400),(None,valid().to_string(),415),(Some("text/plain"),valid().to_string(),415),(Some("application/json"),"x".repeat(5000),413)]{assert_eq!(send(app.clone(),PATH,Some("operator"),ct,body).await.0,status);}
        assert_eq!(
            send(
                app.clone(),
                &format!("{PATH}?actor=spoofed"),
                Some("operator"),
                Some("application/json"),
                valid().to_string()
            )
            .await
            .0,
            400
        );
        assert!(repo.calls.lock().unwrap().is_empty());
        let mut body = valid();
        body["expected_transition_version"] = json!(i64::MAX.to_string());
        assert_eq!(post(app, body).await.0, 200);
        let calls = repo.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0.job_id.as_str(), "job");
        assert_eq!(calls[0].0.effective_user.as_str(), "user");
        assert_eq!(calls[0].1.as_str(), "authenticated-operator");
        assert_eq!(calls[0].2, "provider-recovered");
        assert_eq!(calls[0].3, i64::MAX as u64);
    }
    #[tokio::test]
    async fn success_and_noop_have_exact_noncacheable_readiness_views() {
        for (outcome, expected) in [
            (
                RetryWakeOutcome::Woken {
                    previous_ready_at: UNIX_EPOCH + Duration::from_secs(1),
                    ready_at: UNIX_EPOCH,
                },
                json!({"outcome":"woken","previous_ready_at":"1970-01-01T00:00:01Z","ready_at":"1970-01-01T00:00:00Z"}),
            ),
            (
                RetryWakeOutcome::AlreadyReady {
                    ready_at: UNIX_EPOCH,
                },
                json!({"outcome":"already_ready","previous_ready_at":null,"ready_at":"1970-01-01T00:00:00Z"}),
            ),
        ] {
            let (s, v) = post(
                app(
                    Arc::new(Repository::new(Ok(outcome))),
                    Arc::new(Policy::default()),
                ),
                valid(),
            )
            .await;
            assert_eq!(s, 200);
            assert_eq!(v, expected);
        }
    }
    #[tokio::test]
    async fn refusals_and_failures_expose_only_sanitized_codes_and_wide_versions() {
        for (result, status, code) in [
            (Ok(RetryWakeOutcome::NotFound), 404, "not_found"),
            (Ok(RetryWakeOutcome::NotRetryWait), 409, "not_retry_wait"),
            (Ok(RetryWakeOutcome::NotQueueHead), 409, "not_queue_head"),
            (
                Ok(RetryWakeOutcome::CancellationRequested),
                409,
                "cancellation_requested",
            ),
            (
                Ok(RetryWakeOutcome::BusinessDeadlineElapsed),
                409,
                "business_deadline_elapsed",
            ),
            (
                Err(RetryWakeError::InconsistentState),
                500,
                "inconsistent_state",
            ),
            (Err(RetryWakeError::Unavailable), 503, "unavailable"),
        ] {
            let (s, v) = post(
                app(
                    Arc::new(Repository::new(result)),
                    Arc::new(Policy::default()),
                ),
                valid(),
            )
            .await;
            assert_eq!(s, status);
            assert_eq!(v, json!({"error":{"code":code}}));
        }
        for current in [0, i64::MAX as u64] {
            let (s, v) = post(
                app(
                    Arc::new(Repository::new(Ok(RetryWakeOutcome::StaleVersion {
                        current,
                    }))),
                    Arc::new(Policy::default()),
                ),
                valid(),
            )
            .await;
            assert_eq!(s, 409);
            assert_eq!(
                v,
                json!({"error":{"code":"stale_transition_version","details":{"current_transition_version":current.to_string()}}})
            );
        }
    }
}
