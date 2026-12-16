//! Exercise the crate as an application adapter would, without private modules.

use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use wdrr_scheduler_core::{
    ActorId, AdmissionError, AdmissionFuture, AdmissionOutcome, AdmissionRepository,
    ApplicationReferenceId, AttemptStartFuture, AttemptStartOutcome, AttemptStartRepository,
    CancellationCommand, CancellationEvent, CancellationFuture, CancellationOutcome,
    CancellationRepository, ClaimTiming, ClaimedJob, CoordinatorError, CoordinatorFuture,
    CoordinatorId, CoordinatorLease, CoordinatorRepository, CreditDecision, CursorMove,
    DeclineFuture, DeclineOutcome, DeclineRepository, DeliveryId, EffectiveUserId, ErrorCode,
    EventType, ExecutionTiming, ExecutionTimingError, ExhaustedLeaseEvent,
    ExhaustedLeaseRecoveryBatch, ExhaustedLeaseRecoveryFuture, ExhaustedLeaseRecoveryRepository,
    ExpiryBatch, ExpiryEvent, ExpiryFuture, ExpiryRepository, FailureCompletionFuture,
    FailureCompletionOutcome, FailureCompletionRepository, FailureEvent, HandlerFuture,
    HandlerOutcome, HandoffLimits, HandoffLimitsError, HandoffRecoveryBatch, HandoffRecoveryFuture,
    HandoffRecoveryRepository, InspectionFuture, InspectionPage, InspectionRepository,
    InsufficientWindowEvent, InsufficientWindowRecoveryBatch, InsufficientWindowRecoveryFuture,
    InsufficientWindowRecoveryRepository, JobCost, JobHandler, JobId, JobPayload,
    LeaseRenewalFuture, LeaseRenewalOutcome, LeaseRenewalRepository, LeaseToken,
    LeasedCancellationBatch, LeasedCancellationFuture, LeasedCancellationRecoveryRepository,
    LeasedExpiryBatch, LeasedExpiryEvent, LeasedExpiryFuture, LeasedExpiryRepository, NamespaceId,
    NewJob, OutboxEnvelope, OutboxLimitError, OutboxLimits, OutboxPublisher, PartitionKey,
    PartitionSummary, ProviderId, ProviderLimits, PublishError, PublishFuture, QueueReadiness,
    RetryPolicy, RingPreparationFuture, RingPreparationOutcome, RingPreparationRepository,
    SchedulerConfig, SchedulerFence, StartedAttempt, StartedCancellationFuture,
    StartedCancellationOutcome, StartedCancellationRepository, StartedLeaseRecoveryBatch,
    StartedLeaseRecoveryFuture, StartedLeaseRecoveryRepository, SuccessCompletionFuture,
    SuccessCompletionOutcome, SuccessCompletionRepository, SuccessEvent, TenantId,
    TransitionVersion, UserQueueSummary, UserRateLimit, UserRateScope, WdrConfig, WdrCredit,
    Weight, WorkerId,
};

fn poll_ready<T>(mut future: Pin<Box<dyn Future<Output = T> + Send + '_>>) -> T {
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("synthetic adapter unexpectedly yielded"),
    }
}

fn partition(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant-1").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}

fn job() -> NewJob {
    NewJob {
        id: JobId::new("job-1").unwrap(),
        partition: partition("provider-1"),
        effective_user: EffectiveUserId::new("user-1").unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request-1").unwrap(),
        cost: JobCost::new(2).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1, 2],
        },
        expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000),
    }
}

struct SampleHandler;

struct SampleAdmissionRepository;

struct EmptyCoordinatorRepository;

struct EmptyRingRepository;

struct EmptyAttemptStartRepository;

struct EmptyDeclineRepository;

struct EmptyHandoffRecoveryRepository;

struct EmptyStartedLeaseRecoveryRepository;

struct EmptyLeaseRenewalRepository;

struct EmptySuccessCompletionRepository;

struct EmptyStartedCancellationRepository;

impl StartedCancellationRepository for EmptyStartedCancellationRepository {
    fn acknowledge<'a>(
        &'a self,
        _: &'a StartedAttempt,
        _: &'a CancellationEvent,
        _: OutboxLimits,
    ) -> StartedCancellationFuture<'a> {
        Box::pin(async { Ok(StartedCancellationOutcome::StaleLease) })
    }
}

#[test]
fn application_can_compose_started_cancellation_port() {
    let repository: &dyn StartedCancellationRepository = &EmptyStartedCancellationRepository;
    let claim = ClaimedJob {
        job: job(),
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH,
        handoff_expires_at: SystemTime::UNIX_EPOCH,
        previous_attempts: 0,
    };
    let attempt = StartedAttempt::from_committed_start(claim).unwrap();
    let event = CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.acknowledge(&attempt, &event, OutboxLimits::new(1).unwrap())),
        Ok(StartedCancellationOutcome::StaleLease)
    );
}

struct EmptyFailureCompletionRepository;

struct EmptyExpiryRepository;

struct EmptyLeasedExpiryRepository;

struct EmptyLeasedCancellationRecoveryRepository;

impl LeasedCancellationRecoveryRepository for EmptyLeasedCancellationRecoveryRepository {
    fn recover_requested<'a>(
        &'a self,
        _: NonZeroU16,
        _: &'a CancellationEvent,
        _: OutboxLimits,
    ) -> LeasedCancellationFuture<'a> {
        Box::pin(async { Ok(LeasedCancellationBatch { cancelled: vec![] }) })
    }
}

#[test]
fn application_can_compose_leased_cancellation_recovery_port() {
    let repository: &dyn LeasedCancellationRecoveryRepository =
        &EmptyLeasedCancellationRecoveryRepository;
    let event = CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.recover_requested(
            NonZeroU16::new(1).unwrap(),
            &event,
            OutboxLimits::new(1).unwrap(),
        )),
        Ok(LeasedCancellationBatch { cancelled: vec![] })
    );
}

struct EmptyCancellationRepository;

impl CancellationRepository for EmptyCancellationRepository {
    fn cancel<'a>(
        &'a self,
        _: &'a CancellationCommand,
        _: &'a CancellationEvent,
        _: OutboxLimits,
    ) -> CancellationFuture<'a> {
        Box::pin(async { Ok(CancellationOutcome::NotFound) })
    }
}

#[test]
fn application_can_compose_cancellation_port() {
    let repository: &dyn CancellationRepository = &EmptyCancellationRepository;
    let command = CancellationCommand {
        job_id: JobId::new("job-1").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("requested").unwrap(),
    };
    let event = CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.cancel(&command, &event, OutboxLimits::new(1).unwrap())),
        Ok(CancellationOutcome::NotFound)
    );
}

impl LeasedExpiryRepository for EmptyLeasedExpiryRepository {
    fn expire_due<'a>(
        &'a self,
        _: NonZeroU16,
        _: &'a LeasedExpiryEvent,
        _: OutboxLimits,
    ) -> LeasedExpiryFuture<'a> {
        Box::pin(async { Ok(LeasedExpiryBatch { expired: vec![] }) })
    }
}

#[test]
fn application_can_compose_leased_expiry_port() {
    let repository: &dyn LeasedExpiryRepository = &EmptyLeasedExpiryRepository;
    let event = LeasedExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.expire_due(
            NonZeroU16::new(1).unwrap(),
            &event,
            OutboxLimits::new(1).unwrap(),
        )),
        Ok(LeasedExpiryBatch { expired: vec![] })
    );
}

struct EmptyExhaustedLeaseRecoveryRepository;

impl ExhaustedLeaseRecoveryRepository for EmptyExhaustedLeaseRecoveryRepository {
    fn fail_exhausted<'a>(
        &'a self,
        _: NonZeroU16,
        _: RetryPolicy,
        _: &'a ExhaustedLeaseEvent,
        _: OutboxLimits,
    ) -> ExhaustedLeaseRecoveryFuture<'a> {
        Box::pin(async { Ok(ExhaustedLeaseRecoveryBatch { failed: vec![] }) })
    }
}

#[test]
fn application_can_compose_exhausted_lease_recovery_port() {
    let repository: &dyn ExhaustedLeaseRecoveryRepository = &EmptyExhaustedLeaseRecoveryRepository;
    let event = ExhaustedLeaseEvent {
        event_type: EventType::new("job.failed").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.fail_exhausted(
            NonZeroU16::new(1).unwrap(),
            RetryPolicy::new(2).unwrap(),
            &event,
            OutboxLimits::new(1).unwrap(),
        )),
        Ok(ExhaustedLeaseRecoveryBatch { failed: vec![] })
    );
}

impl ExpiryRepository for EmptyExpiryRepository {
    fn expire_due<'a>(
        &'a self,
        _: NonZeroU16,
        _: &'a ExpiryEvent,
        _: OutboxLimits,
    ) -> ExpiryFuture<'a> {
        Box::pin(async { Ok(ExpiryBatch { expired: vec![] }) })
    }
}

#[test]
fn application_can_compose_expiry_port() {
    let repository: &dyn ExpiryRepository = &EmptyExpiryRepository;
    let event = ExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.expire_due(
            NonZeroU16::new(1).unwrap(),
            &event,
            OutboxLimits::new(1).unwrap(),
        )),
        Ok(ExpiryBatch { expired: vec![] })
    );
}

impl FailureCompletionRepository for EmptyFailureCompletionRepository {
    fn complete_failure<'a>(
        &'a self,
        _: &'a StartedAttempt,
        _: &'a FailureEvent,
        _: OutboxLimits,
    ) -> FailureCompletionFuture<'a> {
        Box::pin(async { Ok(FailureCompletionOutcome::StaleLease) })
    }
}

#[test]
fn application_can_compose_failure_completion_port() {
    let repository: &dyn FailureCompletionRepository = &EmptyFailureCompletionRepository;
    let claim = ClaimedJob {
        job: job(),
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH,
        handoff_expires_at: SystemTime::UNIX_EPOCH,
        previous_attempts: 0,
    };
    let attempt = StartedAttempt::from_committed_start(claim).unwrap();
    let event = FailureEvent {
        event_type: EventType::new("job.failed").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1],
    };
    assert_eq!(
        poll_ready(repository.complete_failure(&attempt, &event, OutboxLimits::new(1).unwrap())),
        Ok(FailureCompletionOutcome::StaleLease)
    );
}

impl SuccessCompletionRepository for EmptySuccessCompletionRepository {
    fn complete_success<'a>(
        &'a self,
        _: &'a StartedAttempt,
        _: &'a SuccessEvent,
        _: OutboxLimits,
    ) -> SuccessCompletionFuture<'a> {
        Box::pin(async { Ok(SuccessCompletionOutcome::StaleLease) })
    }
}

#[test]
fn application_can_compose_success_completion_port() {
    let repository: &dyn SuccessCompletionRepository = &EmptySuccessCompletionRepository;
    let claim = ClaimedJob {
        job: job(),
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH,
        handoff_expires_at: SystemTime::UNIX_EPOCH,
        previous_attempts: 0,
    };
    let attempt = StartedAttempt::from_committed_start(claim).unwrap();
    let event = SuccessEvent {
        event_type: EventType::new("job.succeeded").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1],
    };
    assert_eq!(
        poll_ready(repository.complete_success(&attempt, &event, OutboxLimits::new(1).unwrap())),
        Ok(SuccessCompletionOutcome::StaleLease)
    );
}

impl LeaseRenewalRepository for EmptyLeaseRenewalRepository {
    fn renew<'a>(&'a self, _: &'a StartedAttempt, _: Duration) -> LeaseRenewalFuture<'a> {
        Box::pin(async { Ok(LeaseRenewalOutcome::StaleLease) })
    }
}

#[test]
fn application_can_compose_lease_renewal_port() {
    let repository: &dyn LeaseRenewalRepository = &EmptyLeaseRenewalRepository;
    let claim = ClaimedJob {
        job: job(),
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH,
        handoff_expires_at: SystemTime::UNIX_EPOCH,
        previous_attempts: 0,
    };
    let attempt = StartedAttempt::from_committed_start(claim).unwrap();
    assert_eq!(
        poll_ready(repository.renew(&attempt, Duration::from_secs(1))),
        Ok(LeaseRenewalOutcome::StaleLease)
    );
}

impl HandoffRecoveryRepository for EmptyHandoffRecoveryRepository {
    fn recover_expired(&self, _: NonZeroU16) -> HandoffRecoveryFuture<'_> {
        Box::pin(async { Ok(HandoffRecoveryBatch { recovered: vec![] }) })
    }
}

#[test]
fn application_can_compose_handoff_recovery_port() {
    let repository: &dyn HandoffRecoveryRepository = &EmptyHandoffRecoveryRepository;
    assert!(
        poll_ready(repository.recover_expired(NonZeroU16::new(1).unwrap()))
            .unwrap()
            .recovered
            .is_empty()
    );
}

impl StartedLeaseRecoveryRepository for EmptyStartedLeaseRecoveryRepository {
    fn recover_expired(
        &self,
        _: NonZeroU16,
        _: RetryPolicy,
        _: Duration,
    ) -> StartedLeaseRecoveryFuture<'_> {
        Box::pin(async { Ok(StartedLeaseRecoveryBatch { retried: vec![] }) })
    }
}

#[test]
fn application_can_compose_started_lease_recovery_port() {
    let repository: &dyn StartedLeaseRecoveryRepository = &EmptyStartedLeaseRecoveryRepository;
    assert!(
        poll_ready(repository.recover_expired(
            NonZeroU16::new(1).unwrap(),
            RetryPolicy::new(2).unwrap(),
            Duration::from_secs(1),
        ))
        .unwrap()
        .retried
        .is_empty()
    );
}

impl DeclineRepository for EmptyDeclineRepository {
    fn decline<'a>(&'a self, _: &'a ClaimedJob) -> DeclineFuture<'a> {
        Box::pin(async { Ok(DeclineOutcome::StaleLease) })
    }
}

impl AttemptStartRepository for EmptyAttemptStartRepository {
    fn start<'a>(&'a self, _: &'a ClaimedJob) -> AttemptStartFuture<'a> {
        Box::pin(async { Ok(AttemptStartOutcome::StaleLease) })
    }
}

#[test]
fn application_can_compose_attempt_start_port() {
    let repository: &dyn AttemptStartRepository = &EmptyAttemptStartRepository;
    let claim = ClaimedJob {
        job: job(),
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH,
        handoff_expires_at: SystemTime::UNIX_EPOCH,
        previous_attempts: 0,
    };
    assert_eq!(
        poll_ready(repository.start(&claim)),
        Ok(AttemptStartOutcome::StaleLease)
    );
    let decline: &dyn DeclineRepository = &EmptyDeclineRepository;
    assert_eq!(
        poll_ready(decline.decline(&claim)),
        Ok(DeclineOutcome::StaleLease)
    );
}

impl RingPreparationRepository for EmptyRingRepository {
    fn prepare<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: NonZeroU16,
        _: ClaimTiming,
    ) -> RingPreparationFuture<'a> {
        Box::pin(async { Ok(RingPreparationOutcome::NoActiveQueue) })
    }
}

#[test]
fn application_can_request_provisional_ring_preparation() {
    let timing = ExecutionTiming::new(
        Duration::from_secs(1),
        Duration::from_secs(5),
        Duration::from_secs(10),
    )
    .unwrap();
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(1),
        Duration::from_secs(1),
        ProviderLimits::new(Duration::from_secs(1), 1).unwrap(),
        timing,
    )
    .unwrap();
    let repository: &dyn RingPreparationRepository = &EmptyRingRepository;
    let key = partition("provider-1");
    let owner = CoordinatorId::new("instance-1").unwrap();
    assert_eq!(
        poll_ready(repository.prepare(
            &key,
            &owner,
            SchedulerFence::new(1).unwrap(),
            NonZeroU16::new(1).unwrap(),
            ClaimTiming::new(timing, handoff).unwrap()
        )),
        Ok(RingPreparationOutcome::NoActiveQueue)
    );
}

impl CoordinatorRepository for EmptyCoordinatorRepository {
    fn acquire<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async { Ok(None) })
    }

    fn renew<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn coordinator_lease_requires_exact_positive_signed_microseconds() {
    assert_eq!(
        CoordinatorLease::duration_micros(Duration::from_micros(1)),
        Ok(1)
    );
    for duration in [
        Duration::ZERO,
        Duration::new(1, 1),
        Duration::from_secs(315_537_897_600),
        Duration::from_micros(i64::MAX as u64 + 1),
    ] {
        assert_eq!(
            CoordinatorLease::duration_micros(duration),
            Err(CoordinatorError::InvalidDuration)
        );
    }
}

#[test]
fn application_can_use_coordinator_port() {
    let repository: &dyn CoordinatorRepository = &EmptyCoordinatorRepository;
    let key = partition("provider-1");
    let owner = CoordinatorId::new("instance-1").unwrap();
    assert_eq!(
        poll_ready(repository.acquire(&key, &owner, Duration::from_secs(1))),
        Ok(None)
    );
    assert_eq!(
        poll_ready(repository.renew(
            &key,
            &owner,
            SchedulerFence::new(1).unwrap(),
            Duration::ZERO
        )),
        Ok(None)
    );
    assert_eq!(
        CoordinatorError::InvalidDuration.to_string(),
        "invalid coordinator lease duration"
    );
}

struct EmptyInspectionRepository;

impl InspectionRepository for EmptyInspectionRepository {
    fn partition<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionSummary>> {
        Box::pin(async { Ok(None) })
    }

    fn partitions<'a>(
        &'a self,
        _: &'a InspectionPage,
    ) -> InspectionFuture<'a, Vec<PartitionSummary>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn user_queue<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<UserQueueSummary>> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn application_can_use_bounded_read_only_inspection_port() {
    let repository: &dyn InspectionRepository = &EmptyInspectionRepository;
    let page = InspectionPage::new(None, 10).unwrap();
    assert_eq!(
        poll_ready(repository.partitions(&page)).unwrap(),
        Vec::new()
    );
    assert_eq!(
        poll_ready(repository.partition(&partition("provider-1"))).unwrap(),
        None
    );
}

impl AdmissionRepository for SampleAdmissionRepository {
    fn admit<'a>(&'a self, job: &'a NewJob) -> AdmissionFuture<'a> {
        Box::pin(async move {
            if job.id.as_str() == "job-1" {
                Ok(AdmissionOutcome::AlreadyPresent)
            } else {
                Err(AdmissionError::ConflictingJobId)
            }
        })
    }
}

impl JobHandler for SampleHandler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            assert_eq!(attempt.claim().job.id.as_str(), "job-1");
            assert_eq!(attempt.attempt_number().get(), 1);
            HandlerOutcome::Succeeded
        })
    }
}

struct SamplePublisher;

impl OutboxPublisher for SamplePublisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            if envelope.delivery_id.as_str() == "delivery-1" {
                Ok(())
            } else {
                Err(PublishError::new(
                    ErrorCode::new("bad-delivery-id").unwrap(),
                ))
            }
        })
    }
}

#[test]
fn application_can_validate_job_and_use_both_async_ports() {
    let config = SchedulerConfig::new(
        WdrConfig::new(2, 3, 4, 6).unwrap(),
        UserRateScope::TenantGlobal,
        16,
    )
    .unwrap();
    assert_eq!(config.wdr.base_quantum(), 2);
    assert_eq!(config.wdr.max_weight(), 3);
    assert_eq!(config.wdr.max_job_cost(), 4);
    assert_eq!(config.max_inline_payload_bytes(), 16);
    let new_job = job();
    assert_eq!(config.validate_job(&new_job), Ok(()));
    let admission: &dyn AdmissionRepository = &SampleAdmissionRepository;
    assert_eq!(
        poll_ready(admission.admit(&new_job)),
        Ok(AdmissionOutcome::AlreadyPresent)
    );

    let claim = ClaimedJob {
        job: new_job,
        worker: WorkerId::new("worker-1").unwrap(),
        lease_token: LeaseToken::new("lease-1").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000),
        handoff_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(3_000_000_000),
        previous_attempts: 0,
    };
    let handler: &dyn JobHandler = &SampleHandler;
    let attempt = StartedAttempt::from_committed_start(claim).unwrap();
    assert_eq!(
        poll_ready(handler.execute(&attempt)),
        HandlerOutcome::Succeeded
    );

    let envelope = OutboxEnvelope {
        delivery_id: DeliveryId::new("delivery-1").unwrap(),
        job_id: attempt.claim().job.id.clone(),
        transition_version: TransitionVersion::new(1).unwrap(),
        event_type: EventType::new("job.succeeded").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![3, 4],
    };
    assert_eq!(
        OutboxLimits::new(2).unwrap().validate_new_event(&envelope),
        Ok(())
    );
    assert_eq!(
        OutboxLimits::new(1).unwrap().validate_new_event(&envelope),
        Err(OutboxLimitError::BodyTooLarge {
            bytes: 2,
            maximum: 1,
        })
    );
    let publisher: &dyn OutboxPublisher = &SamplePublisher;
    assert_eq!(poll_ready(publisher.publish(&envelope)), Ok(()));
}

#[test]
fn public_value_contracts_keep_replica_independent_scopes() {
    let config = WdrConfig::new(2, 3, 4, 6).unwrap();
    assert_eq!(
        config.quantum_for(Weight::new(3).unwrap()).unwrap().get(),
        6
    );
    assert!(RetryPolicy::new(2).unwrap().may_retry_after(1));
    assert_eq!(SchedulerFence::new(1).unwrap().get(), 1);

    let user = EffectiveUserId::new("user-1").unwrap();
    let a = partition("provider-1");
    let b = partition("provider-2");
    assert_ne!(
        UserRateScope::ProviderOnly.key(&a, &user),
        UserRateScope::ProviderOnly.key(&b, &user)
    );
    assert_eq!(
        UserRateScope::TenantGlobal.key(&a, &user),
        UserRateScope::TenantGlobal.key(&b, &user)
    );
}

#[test]
fn application_can_validate_worker_timing_without_a_runtime() {
    let timing = ExecutionTiming::new(
        Duration::from_secs(2),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )
    .unwrap();
    assert_eq!(timing.handler_timeout(), Duration::from_secs(2));
    assert_eq!(timing.lease_duration(), Duration::from_secs(3));
    assert_eq!(timing.max_lease_lifetime(), Duration::from_secs(9));
    assert_eq!(
        ExecutionTiming::new(
            Duration::from_secs(3),
            Duration::from_secs(3),
            Duration::from_secs(9)
        ),
        Err(ExecutionTimingError::HandlerTimeoutNotBelowLease)
    );
}

#[test]
fn application_can_configure_independent_provider_ceilings() {
    let limits = ProviderLimits::new(Duration::from_nanos(1_001), 3).unwrap();
    assert_eq!(limits.start_interval(), Duration::from_micros(2));
    assert_eq!(limits.max_in_flight(), 3);
}

#[test]
fn application_can_configure_user_rate_independently_of_provider_rate() {
    let provider = ProviderLimits::new(Duration::from_millis(10), 2).unwrap();
    let user_limit = UserRateLimit::new(Duration::from_nanos(1_001)).unwrap();
    let user = EffectiveUserId::new("user-1").unwrap();
    let key_a = UserRateScope::TenantGlobal.key(&partition("provider-a"), &user);
    let key_b = UserRateScope::TenantGlobal.key(&partition("provider-b"), &user);

    assert_eq!(user_limit.start_interval(), Duration::from_micros(2));
    assert_eq!(provider.start_interval(), Duration::from_millis(10));
    assert_eq!(key_a, key_b);
}

#[test]
fn application_can_validate_bounded_handoff_without_a_worker() {
    let provider = ProviderLimits::new(Duration::from_millis(10), 2).unwrap();
    let timing = ExecutionTiming::new(
        Duration::from_millis(5),
        Duration::from_millis(10),
        Duration::from_millis(20),
    )
    .unwrap();
    let handoff = HandoffLimits::new(
        2,
        Duration::from_millis(4),
        Duration::from_millis(1),
        provider,
        timing,
    )
    .unwrap();
    let budget = ClaimTiming::new(timing, handoff).unwrap();
    assert_eq!(budget.required_us(), 10_000);
    assert_eq!(budget.start_budget_us(), 6_000);
    assert_eq!(budget.lease_us(), budget.required_us());
    let fractional = ExecutionTiming::new(
        Duration::from_millis(5) + Duration::from_nanos(1),
        Duration::from_millis(10) + Duration::from_nanos(999),
        Duration::from_millis(20),
    )
    .unwrap();
    assert_eq!(
        ClaimTiming::new(fractional, handoff),
        Err(HandoffLimitsError::InsufficientLeaseBudget)
    );
    let overflowing = ExecutionTiming::new(
        Duration::from_millis(1),
        Duration::from_secs(1),
        Duration::MAX,
    )
    .unwrap();
    assert_eq!(
        ClaimTiming::new(overflowing, handoff),
        Err(HandoffLimitsError::ExceedsDatabaseInteger(
            "maximum lease lifetime"
        ))
    );
    assert_eq!(handoff.max_unstarted(), provider.max_in_flight());
    assert_eq!(handoff.handoff_timeout(), Duration::from_millis(4));
    assert_eq!(handoff.safety_margin(), Duration::from_millis(1));
    assert_eq!(
        HandoffLimits::new(
            3,
            Duration::from_millis(4),
            Duration::from_millis(1),
            provider,
            timing,
        ),
        Err(HandoffLimitsError::AboveProviderCapacity {
            max_unstarted: 3,
            max_in_flight: 2,
        })
    );
}

#[test]
fn application_can_evaluate_pure_wdrr_credit_without_claiming() {
    let config = WdrConfig::new(1, 2, 2, 4).unwrap();
    let mut credit = WdrCredit::default();
    let cost = JobCost::new(1).unwrap();
    assert_eq!(
        credit.visit(config, Weight::new(2).unwrap(), QueueReadiness::Ready(cost)),
        Ok(CreditDecision::Affordable)
    );
    assert_eq!(credit.deficit(), 2);
    assert_eq!(
        credit.commit_claim(config, cost, Some(cost)),
        Ok(CursorMove::Retain)
    );
    assert_eq!(credit.deficit(), 1);
}

struct EmptyInsufficientWindowRepository;

impl InsufficientWindowRecoveryRepository for EmptyInsufficientWindowRepository {
    fn fail_insufficient_window<'a>(
        &'a self,
        _: NonZeroU16,
        _: RetryPolicy,
        _: Duration,
        _: &'a InsufficientWindowEvent,
        _: OutboxLimits,
    ) -> InsufficientWindowRecoveryFuture<'a> {
        Box::pin(async { Ok(InsufficientWindowRecoveryBatch { failed: vec![] }) })
    }
}

#[test]
fn application_can_use_insufficient_window_recovery_port() {
    let repository: &dyn InsufficientWindowRecoveryRepository = &EmptyInsufficientWindowRepository;
    let event = InsufficientWindowEvent {
        event_type: EventType::new("job.failed").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.fail_insufficient_window(
            NonZeroU16::new(1).unwrap(),
            RetryPolicy::new(2).unwrap(),
            Duration::from_secs(1),
            &event,
            OutboxLimits::new(1).unwrap(),
        )),
        Ok(InsufficientWindowRecoveryBatch { failed: vec![] })
    );
}

struct EmptyReconciliationRepository;

impl wdrr_scheduler_core::ReconciliationRepository for EmptyReconciliationRepository {
    fn check_queue<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
        _: wdrr_scheduler_core::ReconciliationLimit,
    ) -> wdrr_scheduler_core::ReconciliationFuture<'a> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn application_can_check_one_queue_with_a_bounded_reconciliation_port() {
    use wdrr_scheduler_core::{ReconciliationLimit, ReconciliationRepository};
    let repository: &dyn ReconciliationRepository = &EmptyReconciliationRepository;
    let partition = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    assert_eq!(
        poll_ready(repository.check_queue(
            &partition,
            &EffectiveUserId::new("user").unwrap(),
            ReconciliationLimit::new(10).unwrap(),
        )),
        Ok(None)
    );
}

struct EmptyPartitionReconciliationRepository;

impl wdrr_scheduler_core::PartitionReconciliationRepository
    for EmptyPartitionReconciliationRepository
{
    fn check_partition<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: wdrr_scheduler_core::ReconciliationLimit,
    ) -> wdrr_scheduler_core::PartitionReconciliationFuture<'a> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn application_can_check_one_partition_with_a_bounded_reconciliation_port() {
    use wdrr_scheduler_core::{PartitionReconciliationRepository, ReconciliationLimit};
    let repository: &dyn PartitionReconciliationRepository =
        &EmptyPartitionReconciliationRepository;
    assert_eq!(
        poll_ready(repository.check_partition(
            &partition("provider-1"),
            ReconciliationLimit::new(10).unwrap(),
        )),
        Ok(None)
    );
}

struct NoopHeadRepairRepository;

impl wdrr_scheduler_core::HeadRepairRepository for NoopHeadRepairRepository {
    fn repair_head<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::HeadRepairCommand,
    ) -> wdrr_scheduler_core::HeadRepairFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::HeadRepairOutcome::NotFound) })
    }
}

#[test]
fn application_can_request_scoped_head_repair() {
    use wdrr_scheduler_core::{
        HeadRepairCommand, HeadRepairOutcome, HeadRepairRepository, ReconciliationLimit,
    };
    let repository: &dyn HeadRepairRepository = &NoopHeadRepairRepository;
    let command = HeadRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("head-drift").unwrap(),
        limit: ReconciliationLimit::new(10).unwrap(),
    };
    assert_eq!(
        poll_ready(repository.repair_head(&command)),
        Ok(HeadRepairOutcome::NotFound)
    );
}

struct NoopQueueRepairRepository;

impl wdrr_scheduler_core::QueueRepairRepository for NoopQueueRepairRepository {
    fn repair_queue<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::QueueRepairCommand,
    ) -> wdrr_scheduler_core::QueueRepairFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::QueueRepairOutcome::NotFound) })
    }
}

#[test]
fn application_can_request_atomic_queue_repair() {
    use wdrr_scheduler_core::{
        QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit,
    };
    let repository: &dyn QueueRepairRepository = &NoopQueueRepairRepository;
    let command = QueueRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("queue-drift").unwrap(),
        limit: ReconciliationLimit::new(10).unwrap(),
    };
    assert_eq!(
        poll_ready(repository.repair_queue(&command)),
        Ok(QueueRepairOutcome::NotFound)
    );
}

struct NoopJobExpiryRepository;
impl wdrr_scheduler_core::JobExpiryRepository for NoopJobExpiryRepository {
    fn expire_job<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::JobExpiryCommand,
        _: &'a ExpiryEvent,
        _: OutboxLimits,
    ) -> wdrr_scheduler_core::JobExpiryFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::JobExpiryOutcome::NotFound) })
    }
}
#[test]
fn application_can_expire_one_job_through_a_public_port() {
    use wdrr_scheduler_core::{JobExpiryCommand, JobExpiryOutcome, JobExpiryRepository};
    let repository: &dyn JobExpiryRepository = &NoopJobExpiryRepository;
    let command = JobExpiryCommand {
        job_id: JobId::new("sample-job").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("deadline").unwrap(),
    };
    let event = ExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.expire_job(&command, &event, OutboxLimits::new(16).unwrap())),
        Ok(JobExpiryOutcome::NotFound)
    );
}

struct NoopPartitionExpiryRepository;
impl wdrr_scheduler_core::PartitionExpiryRepository for NoopPartitionExpiryRepository {
    fn expire_partition<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::PartitionExpiryCommand,
        _: &'a ExpiryEvent,
        _: OutboxLimits,
    ) -> ExpiryFuture<'a> {
        Box::pin(async { Ok(ExpiryBatch { expired: vec![] }) })
    }
}
#[test]
fn application_can_expire_a_partition_through_a_public_port() {
    use wdrr_scheduler_core::{PartitionExpiryCommand, PartitionExpiryRepository};
    let repository: &dyn PartitionExpiryRepository = &NoopPartitionExpiryRepository;
    let command = PartitionExpiryCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("deadline").unwrap(),
        limit: NonZeroU16::new(10).unwrap(),
    };
    let event = ExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    assert_eq!(
        poll_ready(repository.expire_partition(&command, &event, OutboxLimits::new(16).unwrap())),
        Ok(ExpiryBatch { expired: vec![] })
    );
}

struct NoopPolicyControls;
impl wdrr_scheduler_core::PartitionPauseRepository for NoopPolicyControls {
    fn set_paused<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::PartitionPauseCommand,
    ) -> wdrr_scheduler_core::PolicyControlFuture<'a, wdrr_scheduler_core::PartitionPauseOutcome>
    {
        Box::pin(async { Ok(wdrr_scheduler_core::PartitionPauseOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::QueueWeightRepository for NoopPolicyControls {
    fn set_weight<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::QueueWeightCommand,
    ) -> wdrr_scheduler_core::PolicyControlFuture<'a, wdrr_scheduler_core::QueueWeightOutcome> {
        Box::pin(async { Ok(wdrr_scheduler_core::QueueWeightOutcome::NotFound) })
    }
}
#[test]
fn application_can_compose_audited_policy_controls() {
    use wdrr_scheduler_core::{
        PartitionPauseCommand, PartitionPauseOutcome, PartitionPauseRepository, QueueWeightCommand,
        QueueWeightOutcome, QueueWeightRepository,
    };
    let pause = PartitionPauseCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("maintenance").unwrap(),
        paused: true,
    };
    let weights = QueueWeightCommand {
        partition: pause.partition.clone(),
        effective_user: EffectiveUserId::new("user").unwrap(),
        actor: pause.actor.clone(),
        reason: pause.reason.clone(),
        weight: Weight::new(2).unwrap(),
    };
    let pause_repository: &dyn PartitionPauseRepository = &NoopPolicyControls;
    let weight_repository: &dyn QueueWeightRepository = &NoopPolicyControls;
    assert_eq!(
        poll_ready(pause_repository.set_paused(&pause)),
        Ok(PartitionPauseOutcome::NotFound)
    );
    assert_eq!(
        poll_ready(weight_repository.set_weight(&weights)),
        Ok(QueueWeightOutcome::NotFound)
    );
}

struct NoopJobInspection;
impl wdrr_scheduler_core::JobInspectionRepository for NoopJobInspection {
    fn job<'a>(
        &'a self,
        _: &'a JobId,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::JobSummary>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_inspect_a_job_without_execution_authority() {
    let repository: &dyn wdrr_scheduler_core::JobInspectionRepository = &NoopJobInspection;
    assert_eq!(
        poll_ready(repository.job(&JobId::new("job").unwrap())),
        Ok(None)
    );
}

struct NoopDeliveryInspection;
impl wdrr_scheduler_core::JobDeliveryInspectionRepository for NoopDeliveryInspection {
    fn job_deliveries<'a>(
        &'a self,
        _: &'a JobId,
        _: &'a wdrr_scheduler_core::DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Vec<wdrr_scheduler_core::DeliverySummary>> {
        Box::pin(async { Ok(vec![]) })
    }
}
#[test]
fn application_can_page_delivery_metadata_without_event_bodies() {
    let repository: &dyn wdrr_scheduler_core::JobDeliveryInspectionRepository =
        &NoopDeliveryInspection;
    let page = wdrr_scheduler_core::DeliveryInspectionPage::new(
        Some(TransitionVersion::new(2).unwrap()),
        10,
    )
    .unwrap();
    assert!(
        poll_ready(repository.job_deliveries(&JobId::new("job").unwrap(), &page))
            .unwrap()
            .is_empty()
    );
}

struct NoopOutboxBacklog;
impl wdrr_scheduler_core::OutboxBacklogInspectionRepository for NoopOutboxBacklog {
    fn unpublished_deliveries<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::OutboxBacklogPage,
    ) -> InspectionFuture<'a, Vec<wdrr_scheduler_core::DeliverySummary>> {
        Box::pin(async { Ok(vec![]) })
    }
}
#[test]
fn application_can_inspect_the_global_unpublished_backlog() {
    let repository: &dyn wdrr_scheduler_core::OutboxBacklogInspectionRepository =
        &NoopOutboxBacklog;
    let page = wdrr_scheduler_core::OutboxBacklogPage::new(None, 10).unwrap();
    assert!(
        poll_ready(repository.unpublished_deliveries(&page))
            .unwrap()
            .is_empty()
    );
}

impl wdrr_scheduler_core::OutboxHealthInspectionRepository for NoopOutboxBacklog {
    fn backlog_health<'a>(
        &'a self,
        _: wdrr_scheduler_core::OutboxHealthLimit,
    ) -> InspectionFuture<'a, wdrr_scheduler_core::OutboxBacklogHealth> {
        Box::pin(async {
            Ok(wdrr_scheduler_core::OutboxBacklogHealth {
                observed_at: SystemTime::UNIX_EPOCH,
                sampled_count: 0,
                complete: true,
                oldest_created_at: None,
                ready_to_claim: 0,
                not_yet_eligible: 0,
                claimed: 0,
                generation_exhausted: 0,
            })
        })
    }
}
#[test]
fn application_can_read_a_bounded_outbox_health_sample() {
    let repository: &dyn wdrr_scheduler_core::OutboxHealthInspectionRepository = &NoopOutboxBacklog;
    let health = poll_ready(
        repository.backlog_health(wdrr_scheduler_core::OutboxHealthLimit::new(10).unwrap()),
    )
    .unwrap();
    assert!(health.complete);
    assert_eq!(health.sampled_count, 0);
}

struct NoopQueueDispatch;
impl wdrr_scheduler_core::QueueDispatchInspectionRepository for NoopQueueDispatch {
    fn queue_dispatch<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::QueueDispatchSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_inspect_queue_dispatch_blockers_without_claiming() {
    let repository: &dyn wdrr_scheduler_core::QueueDispatchInspectionRepository =
        &NoopQueueDispatch;
    let key = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    assert_eq!(
        poll_ready(repository.queue_dispatch(&key, &EffectiveUserId::new("user").unwrap())),
        Ok(None)
    );
}

struct NoopProviderRate;
impl wdrr_scheduler_core::ProviderRateRepository for NoopProviderRate {
    fn set_provider_rate<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::ProviderRateCommand,
    ) -> wdrr_scheduler_core::ProviderRateFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::ProviderRateOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::ProviderRateInspectionRepository for NoopProviderRate {
    fn provider_rate<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::ProviderRateSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_change_and_inspect_provider_spacing_independently() {
    use wdrr_scheduler_core::{
        ProviderRateCommand, ProviderRateInspectionRepository, ProviderRateLimit,
        ProviderRateOutcome, ProviderRateRepository,
    };
    let command = ProviderRateCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("rate-tuning").unwrap(),
        rate: ProviderRateLimit::new(Duration::from_nanos(1001)).unwrap(),
    };
    assert_eq!(command.rate.start_interval(), Duration::from_micros(2));
    assert!(ProviderRateLimit::new(Duration::ZERO).is_err());
    assert!(ProviderRateLimit::new(Duration::MAX).is_err());
    let writer: &dyn ProviderRateRepository = &NoopProviderRate;
    let reader: &dyn ProviderRateInspectionRepository = &NoopProviderRate;
    assert_eq!(
        poll_ready(writer.set_provider_rate(&command)),
        Ok(ProviderRateOutcome::NotFound)
    );
    assert_eq!(
        poll_ready(reader.provider_rate(&command.partition)),
        Ok(None)
    );
}

struct NoopOperationalControls;
impl wdrr_scheduler_core::PartitionDrainRepository for NoopOperationalControls {
    fn set_draining<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::PartitionDrainCommand,
    ) -> wdrr_scheduler_core::PolicyControlFuture<'a, wdrr_scheduler_core::PartitionDrainOutcome>
    {
        Box::pin(async { Ok(wdrr_scheduler_core::PartitionDrainOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::ProviderConcurrencyRepository for NoopOperationalControls {
    fn set_concurrency<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::ProviderConcurrencyCommand,
    ) -> wdrr_scheduler_core::ProviderConcurrencyFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::ProviderConcurrencyOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::ProviderConcurrencyInspectionRepository for NoopOperationalControls {
    fn provider_concurrency<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::ProviderConcurrencySnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_drain_and_change_concurrency_through_separate_ports() {
    use wdrr_scheduler_core::*;
    let drain = PartitionDrainCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("maintenance").unwrap(),
        draining: true,
    };
    let control: &dyn PartitionDrainRepository = &NoopOperationalControls;
    assert_eq!(
        poll_ready(control.set_draining(&drain)),
        Ok(PartitionDrainOutcome::NotFound)
    );
    let command = ProviderConcurrencyCommand {
        partition: drain.partition,
        actor: drain.actor,
        reason: drain.reason,
        max_in_flight: std::num::NonZeroU32::new(2).unwrap(),
    };
    let control: &dyn ProviderConcurrencyRepository = &NoopOperationalControls;
    assert_eq!(
        poll_ready(control.set_concurrency(&command)),
        Ok(ProviderConcurrencyOutcome::NotFound)
    );
    let inspection: &dyn ProviderConcurrencyInspectionRepository = &NoopOperationalControls;
    assert_eq!(
        poll_ready(inspection.provider_concurrency(&command.partition)),
        Ok(None)
    );
}

struct NoopUnstartedCapacity;
impl wdrr_scheduler_core::UnstartedCapacityRepository for NoopUnstartedCapacity {
    fn set_unstarted_capacity<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::UnstartedCapacityCommand,
    ) -> wdrr_scheduler_core::UnstartedCapacityFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::UnstartedCapacityOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::UnstartedCapacityInspectionRepository for NoopUnstartedCapacity {
    fn unstarted_capacity<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::UnstartedCapacitySnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_change_and_inspect_unstarted_capacity() {
    use wdrr_scheduler_core::*;
    let command = UnstartedCapacityCommand {
        partition: partition("provider"),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("handoff-tuning").unwrap(),
        max_unstarted: std::num::NonZeroU32::new(1).unwrap(),
    };
    let writer: &dyn UnstartedCapacityRepository = &NoopUnstartedCapacity;
    assert_eq!(
        poll_ready(writer.set_unstarted_capacity(&command)),
        Ok(UnstartedCapacityOutcome::NotFound)
    );
    let reader: &dyn UnstartedCapacityInspectionRepository = &NoopUnstartedCapacity;
    assert_eq!(
        poll_ready(reader.unstarted_capacity(&command.partition)),
        Ok(None)
    );
}

struct NoopPartitionHealth;
impl wdrr_scheduler_core::PartitionHealthInspectionRepository for NoopPartitionHealth {
    fn partition_health<'a>(
        &'a self,
        _: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::PartitionHealth>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_inspect_partition_health_without_scheduling_authority() {
    let repository: &dyn wdrr_scheduler_core::PartitionHealthInspectionRepository =
        &NoopPartitionHealth;
    assert_eq!(
        poll_ready(repository.partition_health(&partition("provider"))),
        Ok(None)
    );
}

struct NoopActiveQueues;
impl wdrr_scheduler_core::ActiveQueueInspectionRepository for NoopActiveQueues {
    fn active_queues<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a wdrr_scheduler_core::ActiveQueuePage,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::ActiveQueueSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}
#[test]
fn application_can_page_active_queues_with_bounded_database_cursors() {
    use wdrr_scheduler_core::*;
    assert_eq!(
        ActiveQueuePage::new(None, 0),
        Err(ActiveQueuePageError::InvalidLimit)
    );
    assert_eq!(
        ActiveQueuePage::new(None, 101),
        Err(ActiveQueuePageError::InvalidLimit)
    );
    for cursor in [0, i64::MAX as u64 + 1, u64::MAX] {
        assert_eq!(
            ActiveQueuePage::new(Some(cursor), 1),
            Err(ActiveQueuePageError::InvalidCursor)
        );
    }
    let page = ActiveQueuePage::new(Some(i64::MAX as u64), 100).unwrap();
    assert_eq!(
        (page.after_ring_position(), page.limit()),
        (Some(i64::MAX as u64), 100)
    );
    let repository: &dyn ActiveQueueInspectionRepository = &NoopActiveQueues;
    assert_eq!(
        poll_ready(repository.active_queues(&partition("provider"), &page)),
        Ok(None)
    );
}

struct NoopRetryWake;
impl wdrr_scheduler_core::RetryWakeRepository for NoopRetryWake {
    fn wake_retry<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::RetryWakeCommand,
    ) -> wdrr_scheduler_core::RetryWakeFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::RetryWakeOutcome::NotFound) })
    }
}
#[test]
fn application_can_condition_retry_wake_on_an_observed_cycle() {
    use wdrr_scheduler_core::*;
    let command = RetryWakeCommand {
        job_id: JobId::new("job").unwrap(),
        expected_transition_version: TransitionVersion::new(1).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("provider-recovered").unwrap(),
    };
    let repository: &dyn RetryWakeRepository = &NoopRetryWake;
    assert_eq!(
        poll_ready(repository.wake_retry(&command)),
        Ok(RetryWakeOutcome::NotFound)
    );
    assert!(TransitionVersion::new(0).is_err());
    assert!(TransitionVersion::new(i64::MAX as u64 + 1).is_err());
}

struct ScopedInspection;
impl wdrr_scheduler_core::ScopedJobInspectionRepository for ScopedInspection {
    fn scoped_job<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::JobInspectionScope,
    ) -> wdrr_scheduler_core::InspectionFuture<'a, Option<wdrr_scheduler_core::JobSummary>> {
        Box::pin(async { Ok(None) })
    }
    fn scoped_job_deliveries<'a>(
        &'a self,
        scope: &'a wdrr_scheduler_core::JobInspectionScope,
        _: &'a wdrr_scheduler_core::DeliveryInspectionPage,
    ) -> wdrr_scheduler_core::InspectionFuture<'a, Option<wdrr_scheduler_core::JobDeliverySnapshot>>
    {
        Box::pin(async move {
            Ok((scope.job_id.as_str() == "known").then_some(
                wdrr_scheduler_core::JobDeliverySnapshot {
                    deliveries: vec![],
                    next_after_transition_version: None,
                },
            ))
        })
    }
}
#[test]
fn scoped_inspection_is_object_safe_and_distinguishes_missing_from_empty_history() {
    use wdrr_scheduler_core::*;
    let repo: &dyn ScopedJobInspectionRepository = &ScopedInspection;
    let mut scope = JobInspectionScope {
        partition: partition("provider"),
        effective_user: EffectiveUserId::new("user").unwrap(),
        job_id: JobId::new("missing").unwrap(),
    };
    let page = DeliveryInspectionPage::new(None, 1).unwrap();
    assert_eq!(poll_ready(repo.scoped_job(&scope)), Ok(None));
    assert_eq!(
        poll_ready(repo.scoped_job_deliveries(&scope, &page)),
        Ok(None)
    );
    scope.job_id = JobId::new("known").unwrap();
    assert_eq!(
        poll_ready(repo.scoped_job_deliveries(&scope, &page)),
        Ok(Some(JobDeliverySnapshot {
            deliveries: vec![],
            next_after_transition_version: None
        }))
    );
}

struct ScopedWake;
impl wdrr_scheduler_core::ScopedRetryWakeRepository for ScopedWake {
    fn wake_scoped_retry<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::ScopedRetryWakeCommand,
    ) -> wdrr_scheduler_core::RetryWakeFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::RetryWakeOutcome::NotFound) })
    }
}
#[test]
fn application_can_wake_an_observed_retry_with_an_explicit_scope() {
    use wdrr_scheduler_core::*;
    let command = ScopedRetryWakeCommand {
        scope: JobInspectionScope {
            partition: partition("provider"),
            effective_user: EffectiveUserId::new("user").unwrap(),
            job_id: JobId::new("job").unwrap(),
        },
        expected_transition_version: TransitionVersion::new(i64::MAX as u64).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("provider-recovered").unwrap(),
    };
    let repo: &dyn ScopedRetryWakeRepository = &ScopedWake;
    assert_eq!(
        poll_ready(repo.wake_scoped_retry(&command)),
        Ok(RetryWakeOutcome::NotFound)
    );
}

struct ScopedLifecycle;
impl wdrr_scheduler_core::ScopedCancellationRepository for ScopedLifecycle {
    fn cancel_scoped<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::ScopedCancellationCommand,
        _: &'a wdrr_scheduler_core::CancellationEvent,
        _: wdrr_scheduler_core::OutboxLimits,
    ) -> wdrr_scheduler_core::CancellationFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::CancellationOutcome::NotFound) })
    }
}
impl wdrr_scheduler_core::ScopedJobExpiryRepository for ScopedLifecycle {
    fn expire_job_scoped<'a>(
        &'a self,
        _: &'a wdrr_scheduler_core::ScopedJobExpiryCommand,
        _: &'a wdrr_scheduler_core::ExpiryEvent,
        _: wdrr_scheduler_core::OutboxLimits,
    ) -> wdrr_scheduler_core::JobExpiryFuture<'a> {
        Box::pin(async { Ok(wdrr_scheduler_core::JobExpiryOutcome::NotFound) })
    }
}
#[test]
fn applications_supply_scoped_lifecycle_adapters_and_terminal_events() {
    use wdrr_scheduler_core::*;
    let scope = JobInspectionScope {
        partition: partition("provider"),
        effective_user: EffectiveUserId::new("user").unwrap(),
        job_id: JobId::new("job").unwrap(),
    };
    let actor = ActorId::new("operator").unwrap();
    let reason = ErrorCode::new("requested").unwrap();
    let cancel = ScopedCancellationCommand {
        scope: scope.clone(),
        actor: actor.clone(),
        reason: reason.clone(),
    };
    let expire = ScopedJobExpiryCommand {
        scope,
        actor,
        reason,
    };
    let event = CompletionEvent {
        event_type: EventType::new("job.updated").unwrap(),
        payload_version: std::num::NonZeroU16::new(1).unwrap(),
        body: vec![],
    };
    let limits = OutboxLimits::new(64).unwrap();
    let cancel_repo: &dyn ScopedCancellationRepository = &ScopedLifecycle;
    let expiry_repo: &dyn ScopedJobExpiryRepository = &ScopedLifecycle;
    assert_eq!(
        poll_ready(cancel_repo.cancel_scoped(&cancel, &event, limits)),
        Ok(CancellationOutcome::NotFound)
    );
    assert_eq!(
        poll_ready(expiry_repo.expire_job_scoped(&expire, &event, limits)),
        Ok(JobExpiryOutcome::NotFound)
    );
}

#[test]
fn application_can_inspect_bounded_partition_eligibility() {
    use wdrr_scheduler_core::{
        EligibilityLimit, PartitionEligibility, PartitionEligibilityInspectionRepository,
    };
    struct Inspection;
    impl PartitionEligibilityInspectionRepository for Inspection {
        fn partition_eligibility<'a>(
            &'a self,
            _: &'a PartitionKey,
            _: EligibilityLimit,
        ) -> InspectionFuture<'a, Option<PartitionEligibility>> {
            Box::pin(async { Ok(None) })
        }
    }
    let inspection: &dyn PartitionEligibilityInspectionRepository = &Inspection;
    let key = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    assert_eq!(
        poll_ready(inspection.partition_eligibility(&key, EligibilityLimit::new(100).unwrap())),
        Ok(None)
    );
}

#[test]
fn application_can_observe_recovery_without_transport_dependencies() {
    use wdrr_scheduler_core::{RecoveryCategory, RecoveryObservation, RecoveryObserver};
    struct Observer(std::sync::Mutex<Vec<RecoveryObservation>>);
    impl RecoveryObserver for Observer {
        fn observe(&self, event: RecoveryObservation) {
            self.0.lock().unwrap().push(event);
        }
    }
    let concrete = Observer(std::sync::Mutex::new(Vec::new()));
    let observer: &dyn RecoveryObserver = &concrete;
    let event = RecoveryObservation::BatchCompleted {
        category: RecoveryCategory::Handoff,
        transitions: 2,
    };
    observer.observe(event);
    assert_eq!(*concrete.0.lock().unwrap(), vec![event]);
}
