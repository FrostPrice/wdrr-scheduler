use std::{
    num::NonZeroU16,
    task::{Context, Poll, Waker},
    time::{Duration, SystemTime},
};
use wdrr_scheduler_core::*;
#[test]
fn audit_numbers_are_positive_database_bounded_and_distinct_from_job_authority() {
    for invalid in [0, i64::MAX as u64 + 1, u64::MAX] {
        assert_eq!(AuditId::new(invalid), Err(AuditValueError::InvalidId));
        assert_eq!(
            AuditGeneration::new(invalid),
            Err(AuditValueError::InvalidId)
        );
    }
    let receipt = AuditReceipt {
        audit_id: AuditId::new(i64::MAX as u64).unwrap(),
        generation: AuditGeneration::new(1).unwrap(),
    };
    assert_eq!(receipt.audit_id.get(), i64::MAX as u64);
    assert_eq!(receipt.generation.get(), 1);
    for invalid in ["", "\0"] {
        assert!(AuditSourceId::new(invalid).is_err());
        assert!(AuditDestinationId::new(invalid).is_err());
    }
    assert!(AuditSourceId::new("é".repeat(128)).is_err());
    assert_eq!(
        AuditDestinationId::new("reporting").unwrap().as_str(),
        "reporting"
    );
}
#[test]
fn limits_and_lease_have_explicit_structural_bounds_without_defaults() {
    for invalid in [0, 1001, u16::MAX] {
        assert_eq!(
            AuditBackfillLimit::new(invalid),
            Err(AuditValueError::InvalidLimit)
        );
    }
    assert_eq!(AuditBackfillLimit::new(1000).unwrap().get(), 1000);
    for invalid in [0, AuditRecordLimit::MAX_BYTES + 1, usize::MAX] {
        assert_eq!(
            AuditRecordLimit::new(invalid),
            Err(AuditValueError::InvalidLimit)
        );
    }
    assert_eq!(AuditRecordLimit::new(1).unwrap().get(), 1);
    for invalid in [
        Duration::ZERO,
        Duration::from_nanos(1),
        AuditExportLease::MAX + Duration::from_micros(1),
        Duration::MAX,
    ] {
        assert_eq!(
            AuditExportLease::new(invalid),
            Err(AuditValueError::InvalidLease)
        );
    }
    for valid in [Duration::from_micros(1), AuditExportLease::MAX] {
        assert_eq!(AuditExportLease::new(valid).unwrap().duration(), valid);
    }
}
fn record(body: Vec<u8>, limit: usize) -> Result<AuditRecord, AuditValueError> {
    AuditRecord::new(
        AuditId::new(7).unwrap(),
        SystemTime::UNIX_EPOCH - Duration::from_micros(1),
        NonZeroU16::new(1).unwrap(),
        body,
        AuditRecordLimit::new(limit).unwrap(),
    )
}
#[test]
fn record_bounds_apply_to_utf8_bytes_and_debug_excludes_protected_content() {
    assert_eq!(record(vec![], 10), Err(AuditValueError::EmptyBody));
    assert_eq!(record(vec![255], 10), Err(AuditValueError::InvalidUtf8));
    assert_eq!(
        record("é".as_bytes().to_vec(), 1),
        Err(AuditValueError::BodyTooLarge)
    );
    let r = record(b"private-audit-content".to_vec(), 21).unwrap();
    assert_eq!(r.body(), b"private-audit-content");
    assert_eq!(r.id().get(), 7);
    assert_eq!(r.schema_version().get(), 1);
    assert_eq!(
        r.created_at(),
        SystemTime::UNIX_EPOCH - Duration::from_micros(1)
    );
    let debug = format!("{r:?}");
    assert!(!debug.contains("private-audit-content"));
    assert!(debug.contains("body_bytes"));
    let delivery = AuditDelivery {
        receipt: AuditReceipt {
            audit_id: r.id(),
            generation: AuditGeneration::new(2).unwrap(),
        },
        record: r,
        lease_expires_at: SystemTime::UNIX_EPOCH,
    };
    assert!(!format!("{delivery:?}").contains("private-audit-content"));
}
struct Sink;
impl AuditSink for Sink {
    fn store<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a> {
        Box::pin(async move {
            assert_eq!(identity.source.as_str(), "source");
            assert_eq!(record.id().get(), 7);
            Err(AuditSinkError::Conflict)
        })
    }
}
struct Repo;
impl AuditReportingRepository for Repo {
    fn configure<'a>(
        &'a self,
        _: &'a AuditReportingCommand,
    ) -> AuditReportingFuture<'a, AuditReportingOutcome> {
        Box::pin(async { Ok(AuditReportingOutcome::AlreadyConfigured) })
    }
}
impl AuditExportRepository for Repo {
    fn backfill<'a>(
        &'a self,
        _: &'a AuditExportIdentity,
        _: AuditBackfillLimit,
    ) -> AuditReportingFuture<'a, AuditBackfillReport> {
        Box::pin(async {
            Ok(AuditBackfillReport {
                examined: 0,
                enqueued: 0,
                after: None,
                through: None,
                complete: true,
            })
        })
    }
    fn claim<'a>(
        &'a self,
        _: &'a AuditExportIdentity,
        _: AuditExportLease,
        _: AuditRecordLimit,
    ) -> AuditReportingFuture<'a, Option<AuditDelivery>> {
        Box::pin(async { Ok(None) })
    }
    fn acknowledge<'a>(
        &'a self,
        _: &'a AuditExportIdentity,
        _: &'a AuditReceipt,
    ) -> AuditReportingFuture<'a, AuditAcknowledgement> {
        Box::pin(async { Ok(AuditAcknowledgement::Stale) })
    }
}
fn poll<T>(mut future: AuditReportingFuture<'_, T>) -> T {
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(Ok(value)) => value,
        _ => panic!("synthetic port yielded or failed"),
    }
}
#[test]
fn reporting_ports_are_object_safe_send_and_preserve_sink_refusal_and_empty_history() {
    let identity = AuditExportIdentity {
        source: AuditSourceId::new("source").unwrap(),
        destination: AuditDestinationId::new("reporting").unwrap(),
    };
    let configuration: &dyn AuditReportingRepository = &Repo;
    assert_eq!(
        poll(configuration.configure(&AuditReportingCommand {
            identity: identity.clone(),
            actor: ActorId::new("operator").unwrap(),
            reason: ErrorCode::new("configure").unwrap()
        })),
        AuditReportingOutcome::AlreadyConfigured
    );
    let repo: &dyn AuditExportRepository = &Repo;
    assert!(poll(repo.backfill(&identity, AuditBackfillLimit::new(1).unwrap())).complete);
    assert!(
        poll(repo.claim(
            &identity,
            AuditExportLease::new(Duration::from_secs(1)).unwrap(),
            AuditRecordLimit::new(32).unwrap()
        ))
        .is_none()
    );
    let receipt = AuditReceipt {
        audit_id: AuditId::new(7).unwrap(),
        generation: AuditGeneration::new(2).unwrap(),
    };
    assert_eq!(
        poll(repo.acknowledge(&identity, &receipt)),
        AuditAcknowledgement::Stale
    );
    let sink: &dyn AuditSink = &Sink;
    let r = record(b"{}".to_vec(), 2).unwrap();
    let mut future = sink.store(&identity, &r);
    assert!(matches!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(AuditSinkError::Conflict))
    ));
}
#[test]
fn structured_reporting_failures_keep_display_sanitized() {
    let error = AuditExportError::RecordTooLarge {
        audit_id: AuditId::new(9007199254740993).unwrap(),
    };
    assert_eq!(
        error.to_string(),
        "audit record exceeds the configured byte limit"
    );
    assert!(!error.to_string().contains("9007199254740993"));
    assert_eq!(
        AuditSinkError::Conflict.to_string(),
        "audit sink identity/content conflict"
    );
}
