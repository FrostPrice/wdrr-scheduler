use std::{
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};
use tokio::{sync::watch, time::timeout};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::*;

fn settings(left: bool, right: bool) -> RetentionRunSettings {
    let window = RetentionWindow::new(Duration::from_micros(1)).unwrap();
    RetentionRunSettings::new(
        left.then_some(window),
        right.then_some(window),
        RetentionLimit::new(1).unwrap(),
        Duration::from_millis(10),
        Duration::from_millis(1),
        Duration::from_millis(1),
    )
    .unwrap()
}
struct Fake {
    calls: Arc<Mutex<Vec<RetentionCommand>>>,
    stop: watch::Sender<bool>,
    timeout_first: bool,
    failure: Option<RetentionError>,
    stop_after: usize,
}
impl RetentionRepository for Fake {
    fn scrub<'a>(&'a self, command: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async move {
            let count = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(command.clone());
                calls.len()
            };
            if self.timeout_first && count == 1 {
                std::future::pending::<()>().await;
            }
            if count == self.stop_after {
                self.stop.send(true).unwrap();
            }
            if let Some(error) = self.failure {
                return Err(error);
            }
            Ok(RetentionBatch {
                examined: 1,
                scrubbed: 0,
                skipped: 1,
                removed_bytes: 0,
                next: (count < 3).then(|| RetentionCursor {
                    since: UNIX_EPOCH,
                    id: RetentionRecordId::new(format!("row-{count}")).unwrap(),
                }),
            })
        })
    }
}
fn runner(fake: Fake, settings: RetentionRunSettings) -> RetentionRunner<Fake> {
    RetentionRunner::new(
        fake,
        settings,
        ActorId::new("maintenance").unwrap(),
        ErrorCode::new("retention").unwrap(),
    )
}
#[tokio::test]
async fn alternates_classes_and_continues_skips_then_restarts_exhausted_sweep() {
    let (stop, mut rx) = watch::channel(false);
    let calls = Arc::new(Mutex::new(vec![]));
    let runner = runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: false,
            failure: None,
            stop_after: 5,
        },
        settings(true, true),
    );
    timeout(Duration::from_secs(1), runner.run(&mut rx))
        .await
        .unwrap()
        .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].class, RetentionClass::TerminalJobPayload);
    assert_eq!(calls[1].class, RetentionClass::PublishedOutboxBody);
    assert_eq!(calls[2].after.as_ref().unwrap().id.as_str(), "row-1");
    assert_eq!(calls[3].after.as_ref().unwrap().id.as_str(), "row-2");
    assert!(calls[4].after.is_none());
}
#[tokio::test]
async fn timeout_replays_same_cursor_and_disabled_class_is_never_called() {
    let (stop, mut rx) = watch::channel(false);
    let calls = Arc::new(Mutex::new(vec![]));
    let runner = runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: true,
            failure: None,
            stop_after: 2,
        },
        settings(false, true),
    );
    timeout(Duration::from_secs(1), runner.run(&mut rx))
        .await
        .unwrap()
        .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|c| c.class == RetentionClass::PublishedOutboxBody && c.after.is_none())
    );
}
#[tokio::test]
async fn storage_errors_retry_but_corruption_returns_and_initial_shutdown_does_no_work() {
    for (failure, should_fail) in [
        (RetentionError::Unavailable, false),
        (RetentionError::CorruptRow, true),
    ] {
        let (stop, mut rx) = watch::channel(false);
        let calls = Arc::new(Mutex::new(vec![]));
        let runner = runner(
            Fake {
                calls: calls.clone(),
                stop,
                timeout_first: false,
                failure: Some(failure),
                stop_after: 2,
            },
            settings(true, false),
        );
        let result = timeout(Duration::from_secs(1), runner.run(&mut rx))
            .await
            .unwrap();
        assert_eq!(result.is_err(), should_fail);
        assert_eq!(calls.lock().unwrap().len(), if should_fail { 1 } else { 2 });
    }
    let (stop, mut rx) = watch::channel(true);
    let calls = Arc::new(Mutex::new(vec![]));
    runner(
        Fake {
            calls: calls.clone(),
            stop,
            timeout_first: false,
            failure: None,
            stop_after: 1,
        },
        settings(true, false),
    )
    .run(&mut rx)
    .await
    .unwrap();
    assert!(calls.lock().unwrap().is_empty());
}
#[test]
fn rejects_unbounded_or_empty_runner_configuration() {
    let limit = RetentionLimit::new(1).unwrap();
    let window = RetentionWindow::new(Duration::from_secs(1)).unwrap();
    assert!(matches!(
        RetentionRunSettings::new(
            None,
            None,
            limit,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1)
        ),
        Err(RetentionRunError::NoEnabledClass)
    ));
    for duration in [Duration::ZERO, Duration::MAX] {
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                duration,
                Duration::from_secs(1),
                Duration::from_secs(1)
            )
            .is_err()
        );
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                Duration::from_secs(1),
                duration,
                Duration::from_secs(1)
            )
            .is_err()
        );
        assert!(
            RetentionRunSettings::new(
                Some(window),
                None,
                limit,
                Duration::from_secs(1),
                Duration::from_secs(1),
                duration
            )
            .is_err()
        );
    }
}
