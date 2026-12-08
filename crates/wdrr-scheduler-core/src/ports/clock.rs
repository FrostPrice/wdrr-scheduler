use std::time::Duration;

/// Local elapsed time from one instance's arbitrary origin, never Unix time.
/// Implementations must be thread-safe, nonblocking, nonpanicking and monotonic.
/// Consumers must not compare different instances or use this as durable
/// scheduling authority. PostgreSQL owns lease, readiness, rate and expiry time.
pub trait MonotonicClock: Send + Sync {
    fn elapsed(&self) -> Duration;
}
