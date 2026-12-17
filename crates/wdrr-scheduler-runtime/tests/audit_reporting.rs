use std::{
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::sync::{Notify, watch};
use wdrr_scheduler_core::{
    AuditAcknowledgement, AuditBackfillLimit, AuditBackfillReport, AuditDelivery,
    AuditDestinationId, AuditExportError, AuditExportIdentity, AuditExportLease,
    AuditExportRepository, AuditGeneration, AuditId, AuditReceipt, AuditRecord, AuditRecordLimit,
    AuditReportingFuture, AuditSink, AuditSinkError, AuditSinkFuture, AuditSourceId,
};
use wdrr_scheduler_runtime::{
    AuditDeliveryOutcome, AuditReporter, AuditReportingError, AuditReportingSettings,
};

fn identity() -> AuditExportIdentity {
    AuditExportIdentity {
        source: AuditSourceId::new("source").unwrap(),
        destination: AuditDestinationId::new("reporting").unwrap(),
    }
}
fn settings() -> AuditReportingSettings {
    AuditReportingSettings::new(
        AuditBackfillLimit::new(2).unwrap(),
        AuditRecordLimit::new(1024).unwrap(),
        AuditExportLease::new(Duration::from_secs(1)).unwrap(),
        Duration::from_millis(100),
        Duration::from_secs(2),
        Duration::from_secs(3),
        Duration::from_secs(4),
    )
    .unwrap()
}
struct State {
    events: Mutex<Vec<&'static str>>,
    backfill: Mutex<Result<AuditBackfillReport, AuditExportError>>,
    claim: Mutex<Result<Option<AuditDelivery>, AuditExportError>>,
    ack: Mutex<Result<AuditAcknowledgement, AuditExportError>>,
    sink: Mutex<Result<(), AuditSinkError>>,
    hang: AtomicU8,
    release: Notify,
    entered: Notify,
}
impl State {
    async fn enter(&self, name: &'static str, stage: u8) {
        self.events.lock().unwrap().push(name);
        if self.hang.load(Ordering::SeqCst) == stage {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
    fn events(&self) -> Vec<&'static str> {
        self.events.lock().unwrap().clone()
    }
}
#[derive(Clone)]
struct Source(Arc<State>);
#[derive(Clone)]
struct Sink(Arc<State>);
fn fixture() -> (Source, Sink, Arc<State>) {
    let id = AuditId::new(1).unwrap();
    let record = AuditRecord::new(
        id,
        SystemTime::UNIX_EPOCH,
        NonZeroU16::new(1).unwrap(),
        b"{\"synthetic\":true}".to_vec(),
        AuditRecordLimit::new(1024).unwrap(),
    )
    .unwrap();
    let state = Arc::new(State {
        events: Mutex::new(vec![]),
        backfill: Mutex::new(Ok(AuditBackfillReport {
            examined: 2,
            enqueued: 2,
            after: Some(id),
            through: Some(id),
            complete: true,
        })),
        claim: Mutex::new(Ok(Some(AuditDelivery {
            record,
            receipt: AuditReceipt {
                audit_id: id,
                generation: AuditGeneration::new(1).unwrap(),
            },
            lease_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(1),
        }))),
        ack: Mutex::new(Ok(AuditAcknowledgement::Acknowledged)),
        sink: Mutex::new(Ok(())),
        hang: AtomicU8::new(0),
        release: Notify::new(),
        entered: Notify::new(),
    });
    (Source(state.clone()), Sink(state.clone()), state)
}
impl AuditExportRepository for Source {
    fn backfill<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> AuditReportingFuture<'a, AuditBackfillReport> {
        Box::pin(async move {
            assert_eq!(key, &identity());
            assert_eq!(limit.get(), 2);
            self.0.enter("backfill", 1).await;
            *self.0.backfill.lock().unwrap()
        })
    }
    fn claim<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        lease: AuditExportLease,
        limit: AuditRecordLimit,
    ) -> AuditReportingFuture<'a, Option<AuditDelivery>> {
        Box::pin(async move {
            assert_eq!(key, &identity());
            assert_eq!(lease.duration(), Duration::from_secs(1));
            assert_eq!(limit.get(), 1024);
            self.0.enter("claim", 2).await;
            self.0.claim.lock().unwrap().clone()
        })
    }
    fn acknowledge<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        receipt: &'a AuditReceipt,
    ) -> AuditReportingFuture<'a, AuditAcknowledgement> {
        Box::pin(async move {
            assert_eq!(key, &identity());
            assert_eq!(receipt.generation.get(), 1);
            assert_eq!(receipt.audit_id.get(), 1);
            self.0.enter("ack", 4).await;
            *self.0.ack.lock().unwrap()
        })
    }
}
impl AuditSink for Sink {
    fn store<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a> {
        Box::pin(async move {
            assert_eq!(key, &identity());
            assert_eq!(record.id().get(), 1);
            self.0.enter("sink", 3).await;
            *self.0.sink.lock().unwrap()
        })
    }
}

#[test]
fn settings_require_explicit_positive_delays_and_timeout_inside_lease() {
    let backfill = AuditBackfillLimit::new(1).unwrap();
    let body = AuditRecordLimit::new(1).unwrap();
    let lease = AuditExportLease::new(Duration::from_secs(1)).unwrap();
    for timeout in [
        Duration::ZERO,
        Duration::from_secs(1),
        Duration::from_secs(2),
    ] {
        assert_eq!(
            AuditReportingSettings::new(
                backfill,
                body,
                lease,
                timeout,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1)
            ),
            Err(AuditReportingError::InvalidOperationTimeout)
        );
    }
    for delays in [[0, 1, 1], [1, 0, 1], [1, 1, 0]] {
        assert_eq!(
            AuditReportingSettings::new(
                backfill,
                body,
                lease,
                Duration::from_millis(1),
                Duration::from_secs(delays[0]),
                Duration::from_secs(delays[1]),
                Duration::from_secs(delays[2])
            ),
            Err(AuditReportingError::InvalidPollDelay)
        );
    }
}

#[tokio::test]
async fn step_orders_backfill_claim_sink_ack_and_preserves_receipt_replay_or_loss() {
    for (ack, expected) in [
        (AuditAcknowledgement::Acknowledged, true),
        (AuditAcknowledgement::AlreadyAcknowledged, true),
        (AuditAcknowledgement::Stale, false),
    ] {
        let (source, sink, state) = fixture();
        *state.ack.lock().unwrap() = Ok(ack);
        let result = AuditReporter::new(source, identity(), settings())
            .step(&sink)
            .await
            .unwrap();
        assert_eq!(result.backfill.examined, 2);
        assert_eq!(state.events(), ["backfill", "claim", "sink", "ack"]);
        assert_eq!(
            result.delivery,
            if expected {
                AuditDeliveryOutcome::Delivered {
                    audit_id: AuditId::new(1).unwrap(),
                }
            } else {
                AuditDeliveryOutcome::LeaseLost {
                    audit_id: AuditId::new(1).unwrap(),
                }
            }
        );
    }
    let (source, sink, state) = fixture();
    *state.claim.lock().unwrap() = Ok(None);
    let result = AuditReporter::new(source, identity(), settings())
        .step(&sink)
        .await
        .unwrap();
    assert_eq!(result.delivery, AuditDeliveryOutcome::Idle);
    assert_eq!(state.events(), ["backfill", "claim"]);
}

#[tokio::test(start_paused = true)]
async fn delayed_poll_after_timeout_cannot_start_the_sink_or_acknowledge() {
    for stage in [2, 3] {
        let (source, sink, state) = fixture();
        state.hang.store(stage, Ordering::SeqCst);
        let reporter = AuditReporter::new(source, identity(), settings());
        let (result, ()) = tokio::join!(
            biased;
            reporter.step(&sink),
            async {
                state.entered.notified().await;
                state.release.notify_one();
                tokio::time::advance(Duration::from_millis(150)).await;
            }
        );
        assert_eq!(result, Err(AuditReportingError::TimedOut));
        assert_eq!(
            state.events(),
            &["backfill", "claim", "sink"][..usize::from(stage)]
        );
    }
}

#[tokio::test]
async fn source_and_sink_failures_never_authorize_later_operations() {
    for stage in 1..=4 {
        let (source, sink, state) = fixture();
        match stage {
            1 => *state.backfill.lock().unwrap() = Err(AuditExportError::Unavailable),
            2 => *state.claim.lock().unwrap() = Err(AuditExportError::IdentityMismatch),
            3 => *state.sink.lock().unwrap() = Err(AuditSinkError::Conflict),
            _ => *state.ack.lock().unwrap() = Err(AuditExportError::Unavailable),
        }
        let error = AuditReporter::new(source, identity(), settings())
            .step(&sink)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            match stage {
                1 | 4 => AuditReportingError::Source(AuditExportError::Unavailable),
                2 => AuditReportingError::Source(AuditExportError::IdentityMismatch),
                _ => AuditReportingError::Sink(AuditSinkError::Conflict),
            }
        );
        assert_eq!(
            state.events(),
            ["backfill", "claim", "sink", "ack"][..stage as usize]
        );
    }
}

#[tokio::test]
async fn inconsistent_source_receipt_or_oversized_record_never_reaches_sink() {
    for oversized in [false, true] {
        let (source, sink, state) = fixture();
        {
            let mut claim = state.claim.lock().unwrap();
            let delivery = claim.as_mut().unwrap().as_mut().unwrap();
            if oversized {
                delivery.record = AuditRecord::new(
                    delivery.record.id(),
                    SystemTime::UNIX_EPOCH,
                    NonZeroU16::new(1).unwrap(),
                    vec![b'x'; 1025],
                    AuditRecordLimit::new(1025).unwrap(),
                )
                .unwrap();
            } else {
                delivery.receipt.audit_id = AuditId::new(2).unwrap();
            }
        }
        let error = AuditReporter::new(source, identity(), settings())
            .step(&sink)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            AuditReportingError::Source(if oversized {
                AuditExportError::RecordTooLarge {
                    audit_id: AuditId::new(1).unwrap(),
                }
            } else {
                AuditExportError::InconsistentState
            })
        );
        assert_eq!(state.events(), ["backfill", "claim"]);
    }
}

#[tokio::test(start_paused = true)]
async fn each_stage_is_bounded_and_timeout_never_acknowledges_an_uncertain_sink() {
    for stage in 1..=4 {
        let (source, sink, state) = fixture();
        state.hang.store(stage, Ordering::SeqCst);
        let start = tokio::time::Instant::now();
        assert_eq!(
            AuditReporter::new(source, identity(), settings())
                .step(&sink)
                .await,
            Err(AuditReportingError::TimedOut)
        );
        assert_eq!(start.elapsed(), Duration::from_millis(100));
        assert_eq!(
            state.events(),
            ["backfill", "claim", "sink", "ack"][..stage as usize]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_sink_drains_until_timeout_and_drop_stops_new_steps() {
    let (source, sink, state) = fixture();
    state.hang.store(3, Ordering::SeqCst);
    let (sender, mut stop) = watch::channel(false);
    let task = tokio::spawn(async move {
        AuditReporter::new(source, identity(), settings())
            .run(&sink, &mut stop)
            .await
    });
    state.entered.notified().await;
    sender.send(true).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(task.await.unwrap(), Ok(()));
    assert_eq!(state.events(), ["backfill", "claim", "sink"]);
    for closed in [false, true] {
        let (source, sink, state) = fixture();
        let (sender, mut stop) = watch::channel(!closed);
        if closed {
            drop(sender);
        }
        assert_eq!(
            AuditReporter::new(source, identity(), settings())
                .run(&sink, &mut stop)
                .await,
            Ok(())
        );
        assert!(state.events().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn runner_respects_busy_idle_and_retry_delays_and_ignores_false_stop_pulses() {
    for (case, seconds, calls) in [(0, 2, 4), (1, 3, 2), (2, 4, 3), (3, 2, 2), (4, 4, 4)] {
        let (source, sink, state) = fixture();
        match case {
            1 => *state.claim.lock().unwrap() = Ok(None),
            2 => *state.sink.lock().unwrap() = Err(AuditSinkError::Unavailable),
            3 => {
                *state.claim.lock().unwrap() = Ok(None);
                state.backfill.lock().unwrap().as_mut().unwrap().complete = false;
            }
            4 => *state.ack.lock().unwrap() = Ok(AuditAcknowledgement::Stale),
            _ => (),
        }
        let (sender, mut stop) = watch::channel(false);
        let task = tokio::spawn(async move {
            AuditReporter::new(source, identity(), settings())
                .run(&sink, &mut stop)
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(state.events().len(), calls);
        sender.send(false).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(state.events().len(), calls);
        tokio::time::advance(Duration::from_millis(seconds * 1000 - 1)).await;
        tokio::task::yield_now().await;
        assert_eq!(state.events().len(), calls);
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(state.events().len(), calls * 2);
        sender.send(true).unwrap();
        assert_eq!(task.await.unwrap(), Ok(()));
    }
}

#[tokio::test]
async fn runner_returns_permanent_refusals_instead_of_retrying_or_claiming_success() {
    for failure in [AuditSinkError::Conflict, AuditSinkError::UnsupportedVersion] {
        let (source, sink, state) = fixture();
        *state.sink.lock().unwrap() = Err(failure);
        let (_sender, mut stop) = watch::channel(false);
        assert_eq!(
            AuditReporter::new(source, identity(), settings())
                .run(&sink, &mut stop)
                .await,
            Err(AuditReportingError::Sink(failure))
        );
        assert_eq!(state.events(), ["backfill", "claim", "sink"]);
    }
}
