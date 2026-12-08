use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use wdrr_scheduler_core::MonotonicClock;
struct TestClock(AtomicU64);
impl MonotonicClock for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}
#[test]
fn application_clock_port_is_object_safe_and_preserves_elapsed_precision() {
    let clock = TestClock(AtomicU64::new(1));
    let port: &dyn MonotonicClock = &clock;
    assert_eq!(port.elapsed(), Duration::from_nanos(1));
    clock.0.store(1001, Ordering::SeqCst);
    assert_eq!(port.elapsed(), Duration::from_nanos(1001));
}
