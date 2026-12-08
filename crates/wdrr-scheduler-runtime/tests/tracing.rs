#![cfg(feature = "tracing")]

use std::{
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use tokio::sync::watch;
use tracing::{
    Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
    span::{Attributes, Id, Record},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::*;

#[derive(Default)]
struct Observations {
    spans: Vec<String>,
    targets: Vec<String>,
    fields: Vec<(String, String)>,
    entered: usize,
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Observations>>);

struct Fields<'a>(&'a mut Vec<(String, String)>);
impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push((field.name().into(), format!("{value:?}")));
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        let mut observations = self.0.lock().unwrap();
        observations.spans.push(attributes.metadata().name().into());
        observations
            .targets
            .push(attributes.metadata().target().into());
        attributes.record(&mut Fields(&mut observations.fields));
        Id::from_u64(observations.spans.len() as u64)
    }
    fn record(&self, _: &Id, values: &Record<'_>) {
        values.record(&mut Fields(&mut self.0.lock().unwrap().fields));
    }
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut Fields(&mut self.0.lock().unwrap().fields));
    }
    fn enter(&self, _: &Id) {
        self.0.lock().unwrap().entered += 1;
    }
    fn exit(&self, _: &Id) {
        self.0.lock().unwrap().entered -= 1;
    }
}

struct Application;
impl JobHandler for Application {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        panic!("closed storage cannot authorize a handler")
    }
}
impl OutboxPublisher for Application {
    fn publish<'a>(&'a self, _: &'a OutboxEnvelope) -> PublishFuture<'a> {
        panic!("stopped runner cannot publish")
    }
}
impl AuditSink for Application {
    fn store<'a>(&'a self, _: &'a AuditExportIdentity, _: &'a AuditRecord) -> AuditSinkFuture<'a> {
        panic!("closed source cannot authorize a sink call")
    }
}
impl WorkerDecisions for Application {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        unreachable!()
    }
}
impl LeaseTokenSource for Application {
    fn next_token(&self) -> LeaseToken {
        panic!("stopped runner cannot claim")
    }
}

#[tokio::test]
async fn operation_spans_skip_application_inputs_and_do_not_install_a_subscriber() {
    // Close a lazy pool before use: failures are deterministic and no connection
    // or database fixture is needed. All application inputs are synthetic.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://synthetic:private-credential@localhost/synthetic")
        .unwrap();
    pool.close().await;
    let start = PostgresAttemptStartRepository::new(pool.clone());
    let decline = PostgresDeclineRepository::new(pool.clone());
    let success = PostgresSuccessCompletionRepository::new(pool.clone());
    let failure = PostgresFailureCompletionRepository::new(pool.clone());
    let retry = PostgresRetryRepository::new(pool.clone());
    let coordinator = PostgresCoordinatorRepository::new(pool.clone());
    let ring = PostgresRingPreparationRepository::new(pool.clone());
    let claim = PostgresClaimRepository::new(pool.clone());
    let timing = ExecutionTiming::new(
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap();
    let partition = PartitionKey::new(
        NamespaceId::new("private-namespace").unwrap(),
        TenantId::new("private-tenant").unwrap(),
        ProviderId::new("private-provider").unwrap(),
    );
    let owner = CoordinatorId::new("private-owner").unwrap();
    let worker_id = WorkerId::new("private-worker").unwrap();
    let token = LeaseToken::new("private-token").unwrap();
    let worker = || ClaimWorker {
        start: &start,
        decline: &decline,
        success: &success,
        failure: &failure,
        retry: &retry,
        cancellation: &failure,
        handler: &Application,
        decisions: &Application,
        timing,
        retry_policy: RetryPolicy::new(2).unwrap(),
        outbox_limits: OutboxLimits::new(1024).unwrap(),
    };
    let dispatch = PartitionDispatch {
        coordinator: &coordinator,
        ring: &ring,
        claim: &claim,
        partition: &partition,
        owner: &owner,
        coordinator_lease: Duration::from_secs(30),
        visit_budget: NonZeroU16::new(1).unwrap(),
        timing,
        handoff: HandoffLimits::new(
            1,
            Duration::from_secs(2),
            Duration::from_millis(1),
            ProviderLimits::new(Duration::from_micros(1), 1).unwrap(),
            timing,
        )
        .unwrap(),
    };
    let claimed = ClaimedJob {
        job: NewJob {
            id: JobId::new("private-job").unwrap(),
            partition: partition.clone(),
            effective_user: EffectiveUserId::new("private-user").unwrap(),
            original_user: None,
            application_reference: ApplicationReferenceId::new("private-reference").unwrap(),
            cost: JobCost::new(1).unwrap(),
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: b"private-payload".to_vec(),
            },
            expires_at: SystemTime::now() + Duration::from_secs(60),
        },
        worker: worker_id.clone(),
        lease_token: token.clone(),
        lease_expires_at: SystemTime::now() + Duration::from_secs(30),
        handoff_expires_at: SystemTime::now() + Duration::from_secs(2),
        previous_attempts: 0,
    };
    let lanes = PartitionPool::new(vec![PartitionRunner {
        dispatch,
        worker: worker(),
        worker_id: &worker_id,
        tokens: &Application,
        settings: PartitionRunSettings::new(
            Duration::from_secs(2),
            Duration::from_millis(1),
            Duration::from_millis(1),
            NonZeroU16::new(1).unwrap(),
        )
        .unwrap(),
    }])
    .unwrap();
    let outbox = OutboxRunner::new(
        PostgresOutboxDispatcher::new(pool.clone()),
        OutboxRunSettings::new(
            Duration::from_secs(2),
            Duration::from_secs(1),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .unwrap(),
    );
    let reporting = AuditReporter::new(
        PostgresAuditReportingRepository::new(pool.clone()),
        AuditExportIdentity {
            source: AuditSourceId::new("synthetic-private-source").unwrap(),
            destination: AuditDestinationId::new("synthetic-private-destination").unwrap(),
        },
        AuditReportingSettings::new(
            AuditBackfillLimit::new(1).unwrap(),
            AuditRecordLimit::new(1024).unwrap(),
            AuditExportLease::new(Duration::from_secs(2)).unwrap(),
            Duration::from_secs(1),
            Duration::from_millis(1),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .unwrap(),
    );
    let (_stop_tx, mut stop) = watch::channel(true);
    let capture = Capture::default();
    async {
        lanes.run(&mut stop).await.unwrap();
        outbox.run(&Application, &mut stop).await.unwrap();
        assert!(worker().execute(&claimed).await.is_err());
        assert!(dispatch.dispatch_once(&worker_id, &token).await.is_err());
        reporting.run(&Application, &mut stop).await.unwrap();
        assert!(reporting.step(&Application).await.is_err());
    }
    .with_subscriber(capture.clone())
    .await;
    // A completed instrumented call must not leave our subscriber installed.
    // Repeating outside the per-future subscriber must add no captured span.
    outbox.run(&Application, &mut stop).await.unwrap();
    let observations = capture.0.lock().unwrap();
    assert_eq!(
        observations.spans,
        [
            "wdrr.pool.run",
            "wdrr.partition.run",
            "wdrr.outbox.run",
            "wdrr.worker.execute",
            "wdrr.partition.dispatch",
            "wdrr.audit_reporting.run",
            "wdrr.audit_reporting.step"
        ]
    );
    assert_eq!(observations.fields, [("lanes".into(), "1".into())]);
    assert_eq!(
        observations.targets,
        [
            "wdrr_scheduler_runtime::partition_pool",
            "wdrr_scheduler_runtime::partition_runner",
            "wdrr_scheduler_runtime::outbox",
            "wdrr_scheduler_runtime::worker",
            "wdrr_scheduler_runtime::dispatch",
            "wdrr_scheduler_runtime::audit_reporting",
            "wdrr_scheduler_runtime::audit_reporting",
        ]
    );
    assert_eq!(observations.entered, 0);
}
