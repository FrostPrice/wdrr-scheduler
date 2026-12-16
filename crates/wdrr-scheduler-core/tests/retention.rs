use std::{
    future::Future,
    task::{Context, Poll, Waker},
    time::Duration,
};
use wdrr_scheduler_core::*;

#[test]
fn windows_and_candidate_limits_are_explicit_and_bounded() {
    assert_eq!(
        RetentionWindow::new(Duration::ZERO),
        Err(RetentionConfigError::InvalidWindow)
    );
    assert_eq!(
        RetentionWindow::new(Duration::from_nanos(1001)),
        Err(RetentionConfigError::InvalidWindow)
    );
    assert_eq!(
        RetentionWindow::new(Duration::MAX),
        Err(RetentionConfigError::InvalidWindow)
    );
    let max = Duration::from_secs(36_500 * 86_400);
    assert_eq!(RetentionWindow::new(max).unwrap().duration(), max);
    assert!(RetentionWindow::new(max + Duration::from_micros(1)).is_err());
    assert_eq!(
        RetentionLimit::new(0),
        Err(RetentionConfigError::InvalidLimit)
    );
    assert_eq!(
        RetentionLimit::new(101),
        Err(RetentionConfigError::InvalidLimit)
    );
    assert_eq!(RetentionLimit::new(1).unwrap().get(), 1);
    assert_eq!(RetentionLimit::new(100).unwrap().get(), 100);
}

struct Repository;
impl RetentionRepository for Repository {
    fn scrub<'a>(&'a self, _: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async {
            Ok(RetentionBatch {
                examined: 1,
                scrubbed: 0,
                skipped: 1,
                removed_bytes: 0,
                next: Some(RetentionCursor {
                    sweep_started_at: std::time::UNIX_EPOCH,
                    since: std::time::UNIX_EPOCH,
                    id: RetentionRecordId::new("row").unwrap(),
                }),
            })
        })
    }
}
#[test]
fn maintenance_port_is_public_and_object_safe_and_can_continue_past_skipped_rows() {
    let repository: &dyn RetentionRepository = &Repository;
    let command = RetentionCommand {
        class: RetentionClass::TerminalJobPayload,
        window: RetentionWindow::new(Duration::from_micros(1)).unwrap(),
        limit: RetentionLimit::new(1).unwrap(),
        after: None,
        actor: ActorId::new("maintenance").unwrap(),
        reason: ErrorCode::new("retention").unwrap(),
    };
    let mut future = repository.scrub(&command);
    let Poll::Ready(Ok(batch)) =
        Future::poll(future.as_mut(), &mut Context::from_waker(Waker::noop()))
    else {
        panic!("ready report")
    };
    assert_eq!(batch.examined, batch.scrubbed + batch.skipped);
    assert!(batch.next.is_some());
}
