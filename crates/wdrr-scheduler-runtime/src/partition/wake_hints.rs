//! Database-relative wake advice bounded by an existing monotonic polling deadline.
use crate::PartitionRunError;
use std::time::Duration;
use tokio::{
    sync::watch,
    time::{self, Instant},
};
use wdrr_scheduler_core::{
    EligibilityLimit, PartitionKey, PartitionWakeHint, PartitionWakeInspectionRepository,
};

/// Explicit optional read budget and due-hint floor. No deployment defaults.
///
/// The minimum delay must fit each lane's configured idle delay. Advice can only
/// shorten an existing wait; all dispatch authority still comes from PostgreSQL.
///
/// ```
/// use std::time::Duration;
/// use tokio::sync::watch;
/// use wdrr_scheduler_core::{EligibilityLimit, PartitionWakeInspectionRepository};
/// use wdrr_scheduler_runtime::{PartitionRunner, PartitionRunError, PartitionWakeHints};
/// # async fn run(
/// # runner: &PartitionRunner<'_>, source: &dyn PartitionWakeInspectionRepository,
/// # stop: &mut watch::Receiver<bool>, limit: EligibilityLimit,
/// # read_budget: Duration, minimum_delay: Duration,
/// # ) -> Result<(), PartitionRunError> {
/// let hints = PartitionWakeHints::new(source, limit, read_budget, minimum_delay)?;
/// runner.run_with_wake_hints(stop, &hints).await
/// # }
/// ```
#[derive(Clone, Copy)]
pub struct PartitionWakeHints<'a> {
    repository: &'a dyn PartitionWakeInspectionRepository,
    limit: EligibilityLimit,
    timeout: Duration,
    minimum_delay: Duration,
}
impl<'a> PartitionWakeHints<'a> {
    pub fn new(
        repository: &'a dyn PartitionWakeInspectionRepository,
        limit: EligibilityLimit,
        timeout: Duration,
        minimum_delay: Duration,
    ) -> Result<Self, PartitionRunError> {
        let now = Instant::now();
        if timeout.is_zero()
            || minimum_delay.is_zero()
            || now.checked_add(timeout).is_none()
            || now.checked_add(minimum_delay).is_none()
        {
            return Err(PartitionRunError::InvalidTiming);
        }
        Ok(Self {
            repository,
            limit,
            timeout,
            minimum_delay,
        })
    }
    pub(crate) fn validate(&self, idle_delay: Duration) -> Result<(), PartitionRunError> {
        if self.minimum_delay > idle_delay || Instant::now().checked_add(idle_delay).is_none() {
            Err(PartitionRunError::InvalidTiming)
        } else {
            Ok(())
        }
    }
    /// True means shutdown was observed. Never holds the dispatch mutex.
    pub(crate) async fn wait(
        &self,
        partition: &PartitionKey,
        idle_delay: Duration,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<bool, PartitionRunError> {
        if stopped(stop) {
            return Ok(true);
        }
        let began = Instant::now();
        let poll_at = began
            .checked_add(idle_delay)
            .ok_or(PartitionRunError::InvalidTiming)?;
        let read_until = began + self.timeout.min(idle_delay);
        let result = tokio::select! {
            biased;
            _ = stop_requested(stop) => return Ok(true),
            result = crate::polling::timeout_at(read_until, self.repository.partition_wake_hint(partition, self.limit)) => result,
        };
        let mut wake_at = poll_at;
        // A read can finish late within one poll. Ignore that response too.
        let received = Instant::now();
        if let Ok(Ok(Some(hint))) = result
            && received < read_until
            && let Some(delta) = self.relative_delay(&hint)
            && let Some(candidate) = began.checked_add(delta)
            && let Some(floor) = received.checked_add(self.minimum_delay)
        {
            wake_at = candidate.max(floor).min(poll_at);
        }
        // Read time is part of the original wait. A late response or floor
        // cannot move this deadline beyond the configured polling interval.
        tokio::select! {
            biased;
            _ = stop_requested(stop) => Ok(true),
            _ = time::sleep_until(wake_at) => Ok(false),
        }
    }
    fn relative_delay(&self, hint: &PartitionWakeHint) -> Option<Duration> {
        if !hint.complete || hint.sampled_count == 0 || hint.sampled_count > self.limit.get() {
            return None;
        }
        hint.next_timed_opportunity_at?
            .duration_since(hint.observed_at)
            .ok()
    }
}
fn stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}
async fn stop_requested(stop: &mut watch::Receiver<bool>) {
    while !stopped(stop) {
        if stop.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::SystemTime,
    };
    use wdrr_scheduler_core::{
        InspectionError, InspectionFuture, NamespaceId, ProviderId, TenantId,
    };
    struct Source {
        delay: Duration,
        result: Result<Option<PartitionWakeHint>, InspectionError>,
        calls: AtomicUsize,
        completed: AtomicUsize,
    }
    impl PartitionWakeInspectionRepository for Source {
        fn partition_wake_hint<'a>(
            &'a self,
            _: &'a PartitionKey,
            _: EligibilityLimit,
        ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                time::sleep(self.delay).await;
                self.completed.fetch_add(1, Ordering::SeqCst);
                self.result.clone()
            })
        }
    }
    fn key() -> PartitionKey {
        PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        )
    }
    fn hint(delta: u64) -> PartitionWakeHint {
        PartitionWakeHint {
            observed_at: SystemTime::UNIX_EPOCH,
            sampled_count: 1,
            complete: true,
            next_timed_opportunity_at: Some(SystemTime::UNIX_EPOCH + Duration::from_millis(delta)),
        }
    }
    fn source(result: Result<Option<PartitionWakeHint>, InspectionError>, read_ms: u64) -> Source {
        Source {
            delay: Duration::from_millis(read_ms),
            result,
            calls: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
        }
    }
    async fn wait(s: &Source, timeout: u64, floor: u64) -> Duration {
        let h = PartitionWakeHints::new(
            s,
            EligibilityLimit::new(2).unwrap(),
            Duration::from_millis(timeout),
            Duration::from_millis(floor),
        )
        .unwrap();
        let (_tx, mut rx) = watch::channel(false);
        let began = Instant::now();
        assert!(
            !h.wait(&key(), Duration::from_millis(100), &mut rx)
                .await
                .unwrap()
        );
        Instant::now() - began
    }
    fn elapsed(actual: Duration, expected: u64) {
        assert!(
            actual >= Duration::from_millis(expected)
                && actual <= Duration::from_millis(expected + 1),
            "{actual:?}, expected {expected}ms plus at most one timer tick"
        );
    }
    #[test]
    fn explicit_settings_reject_zero_unrepresentable_and_floor_above_polling() {
        let s = source(Ok(None), 0);
        let l = EligibilityLimit::new(1).unwrap();
        for (timeout, floor) in [
            (Duration::ZERO, Duration::from_millis(1)),
            (Duration::from_millis(1), Duration::ZERO),
            (Duration::MAX, Duration::from_millis(1)),
        ] {
            assert!(matches!(
                PartitionWakeHints::new(&s, l, timeout, floor),
                Err(PartitionRunError::InvalidTiming)
            ));
        }
        let h = PartitionWakeHints::new(&s, l, Duration::from_millis(1), Duration::from_millis(2))
            .unwrap();
        assert_eq!(
            h.validate(Duration::from_millis(1)),
            Err(PartitionRunError::InvalidTiming)
        );
    }
    #[tokio::test(start_paused = true)]
    async fn database_relative_duration_shortens_wait_without_local_wall_clock() {
        for observed_at in [
            SystemTime::UNIX_EPOCH,
            SystemTime::UNIX_EPOCH + Duration::from_secs(100_000_000_000),
        ] {
            let mut h = hint(20);
            h.observed_at = observed_at;
            h.next_timed_opportunity_at = Some(observed_at + Duration::from_millis(20));
            elapsed(wait(&source(Ok(Some(h)), 5), 50, 2).await, 20);
        }
    }
    #[tokio::test(start_paused = true)]
    async fn due_hint_uses_floor_after_read_and_late_hint_never_extends_poll() {
        elapsed(wait(&source(Ok(Some(hint(0))), 20), 50, 10).await, 30);
        elapsed(wait(&source(Ok(Some(hint(10000))), 20), 50, 10).await, 100);
        elapsed(wait(&source(Ok(Some(hint(0))), 95), 100, 10).await, 100);
    }
    #[tokio::test(start_paused = true)]
    async fn missing_errors_incomplete_and_malformed_hints_keep_original_poll() {
        let mut malformed = Vec::new();
        let mut h = hint(0);
        h.complete = false;
        malformed.push(h);
        let mut h = hint(0);
        h.sampled_count = 0;
        malformed.push(h);
        let mut h = hint(0);
        h.sampled_count = 3;
        malformed.push(h);
        let mut h = hint(0);
        h.observed_at += Duration::from_secs(1);
        malformed.push(h);
        let mut h = hint(0);
        h.next_timed_opportunity_at = None;
        malformed.push(h);
        for result in [
            Ok(None),
            Err(InspectionError::Unavailable),
            Err(InspectionError::InconsistentState),
        ]
        .into_iter()
        .chain(malformed.into_iter().map(|h| Ok(Some(h))))
        {
            elapsed(wait(&source(result, 20), 50, 2).await, 100);
        }
    }
    #[tokio::test(start_paused = true)]
    async fn timeout_includes_read_time_and_is_capped_by_polling_interval() {
        elapsed(wait(&source(Ok(Some(hint(0))), 1000), 30, 2).await, 100);
        elapsed(wait(&source(Ok(Some(hint(0))), 1000), 300, 2).await, 100);
    }
    #[tokio::test(start_paused = true)]
    async fn late_response_ready_alongside_timeout_keeps_original_poll() {
        let s = source(Ok(Some(hint(0))), 40);
        // Simulate a delayed poll at which both the hint and its timer
        // are ready. The configured read budget has already elapsed.
        let (actual, ()) = tokio::join!(
            biased;
            wait(&s, 30, 2),
            time::advance(Duration::from_millis(50))
        );
        elapsed(actual, 100);
        assert_eq!(s.calls.load(Ordering::SeqCst), 1);
        assert_eq!(s.completed.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_read_or_sleep_and_closed_sender_is_stop() {
        for read_ms in [0, 1000] {
            let s = source(Ok(None), read_ms);
            let h = PartitionWakeHints::new(
                &s,
                EligibilityLimit::new(1).unwrap(),
                Duration::from_millis(500),
                Duration::from_millis(1),
            )
            .unwrap();
            let (tx, mut rx) = watch::channel(false);
            tokio::spawn(async move {
                time::sleep(Duration::from_millis(10)).await;
                tx.send_replace(true);
            });
            let began = Instant::now();
            assert!(
                h.wait(&key(), Duration::from_secs(1), &mut rx)
                    .await
                    .unwrap()
            );
            elapsed(Instant::now() - began, 10);
            assert_eq!(s.calls.load(Ordering::SeqCst), 1);
        }
        let s = source(Ok(None), 0);
        let h = PartitionWakeHints::new(
            &s,
            EligibilityLimit::new(1).unwrap(),
            Duration::from_millis(10),
            Duration::from_millis(1),
        )
        .unwrap();
        let (tx, mut rx) = watch::channel(false);
        drop(tx);
        assert!(
            h.wait(&key(), Duration::from_secs(1), &mut rx)
                .await
                .unwrap()
        );
        assert_eq!(s.calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn false_stop_updates_do_not_restart_read_or_shorten_wait() {
        let s = source(Ok(None), 20);
        let h = PartitionWakeHints::new(
            &s,
            EligibilityLimit::new(1).unwrap(),
            Duration::from_millis(50),
            Duration::from_millis(1),
        )
        .unwrap();
        let (tx, mut rx) = watch::channel(false);
        let extra = tx.clone();
        let task = tokio::spawn(async move {
            for _ in 0..4 {
                time::sleep(Duration::from_millis(10)).await;
                extra.send_replace(false);
            }
        });
        let began = Instant::now();
        assert!(
            !h.wait(&key(), Duration::from_millis(100), &mut rx)
                .await
                .unwrap()
        );
        elapsed(Instant::now() - began, 100);
        assert_eq!(s.calls.load(Ordering::SeqCst), 1);
        task.await.unwrap();
        drop(tx);
    }
}
