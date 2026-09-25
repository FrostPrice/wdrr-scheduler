use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use std::pin::Pin;

use crate::{DeliveryId, ErrorCode, EventType, JobId};

/// A positive, database-bounded transition number for one logical job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TransitionVersion(NonZeroU64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionVersionError {
    Zero,
    ExceedsDatabaseInteger,
}

impl Display for TransitionVersionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero => f.write_str("transition version must be positive"),
            Self::ExceedsDatabaseInteger => {
                f.write_str("transition version exceeds a PostgreSQL BIGINT")
            }
        }
    }
}

impl Error for TransitionVersionError {}

impl TransitionVersion {
    pub fn new(value: u64) -> Result<Self, TransitionVersionError> {
        let value = NonZeroU64::new(value).ok_or(TransitionVersionError::Zero)?;
        if value.get() > i64::MAX as u64 {
            return Err(TransitionVersionError::ExceedsDatabaseInteger);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// One committed scheduler event awaiting application-supplied publication.
///
/// The repository must create this envelope and its stable delivery ID in the
/// same transaction as the job transition. The body is opaque to the publisher;
/// encoding and sensitive-data policy are not chosen by this type. Validate a
/// new event against `OutboxLimits` before inserting it into the durable outbox.
/// Do not log the body or assume a publish call happens exactly once.
#[derive(Clone, PartialEq, Eq)]
pub struct OutboxEnvelope {
    pub delivery_id: DeliveryId,
    pub job_id: JobId,
    pub transition_version: TransitionVersion,
    pub event_type: EventType,
    pub payload_version: NonZeroU16,
    pub body: Vec<u8>,
}

/// Configured admission limit for new durable outbox event bodies.
///
/// The application chooses the numeric limit. Existing committed envelopes
/// remain publishable after a policy change, so this is not a publisher check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxLimits {
    max_body_bytes: NonZeroUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxLimitError {
    ZeroLimit,
    ExceedsDatabaseInteger,
    BodyTooLarge { bytes: usize, maximum: usize },
}

impl Display for OutboxLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroLimit => f.write_str("outbox body limit must be positive"),
            Self::ExceedsDatabaseInteger => {
                f.write_str("outbox body limit exceeds a PostgreSQL BIGINT")
            }
            Self::BodyTooLarge { bytes, maximum } => {
                write!(f, "outbox body has {bytes} bytes; maximum is {maximum}")
            }
        }
    }
}

impl Error for OutboxLimitError {}

impl OutboxLimits {
    pub fn new(max_body_bytes: usize) -> Result<Self, OutboxLimitError> {
        let max_body_bytes =
            NonZeroUsize::new(max_body_bytes).ok_or(OutboxLimitError::ZeroLimit)?;
        if (max_body_bytes.get() as u128) > i64::MAX as u128 {
            return Err(OutboxLimitError::ExceedsDatabaseInteger);
        }
        Ok(Self { max_body_bytes })
    }

    pub fn max_body_bytes(self) -> usize {
        self.max_body_bytes.get()
    }

    /// Call before persisting a new event, not before publishing an old one.
    pub fn validate_new_event(self, envelope: &OutboxEnvelope) -> Result<(), OutboxLimitError> {
        let bytes = envelope.body.len();
        let maximum = self.max_body_bytes();
        if bytes > maximum {
            return Err(OutboxLimitError::BodyTooLarge { bytes, maximum });
        }
        Ok(())
    }
}

/// Sanitized failure code; an unsuccessful publish leaves the row retryable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishError {
    code: ErrorCode,
}

impl PublishError {
    pub fn new(code: ErrorCode) -> Self {
        Self { code }
    }

    pub fn code(&self) -> &ErrorCode {
        &self.code
    }
}

impl Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("outbox publication failed")
    }
}

impl Error for PublishError {}

/// Runtime-neutral future returned by an application publisher.
pub type PublishFuture<'a> = Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + 'a>>;

/// Sends committed outbox events through an application-chosen transport.
///
/// The caller invokes this outside a database transaction. `Ok(())` means the
/// transport accepted this delivery, after which the caller may durably mark
/// its row as published. A crash between those steps can repeat the same
/// delivery ID; consumers must deduplicate it. `Err` leaves the row pending.
pub trait OutboxPublisher: Send + Sync {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a>;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    use super::*;

    struct FailOncePublisher {
        attempts: AtomicUsize,
    }

    impl OutboxPublisher for FailOncePublisher {
        fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
            Box::pin(async move {
                assert_eq!(envelope.delivery_id.as_str(), "delivery-1");
                if self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    Err(PublishError::new(ErrorCode::new("unavailable").unwrap()))
                } else {
                    Ok(())
                }
            })
        }
    }

    fn poll_once(future: &mut PublishFuture<'_>) -> Poll<Result<(), PublishError>> {
        let mut context = Context::from_waker(Waker::noop());
        future.as_mut().poll(&mut context)
    }

    #[test]
    fn transition_version_is_positive_and_fits_the_database() {
        assert_eq!(TransitionVersion::new(0), Err(TransitionVersionError::Zero));
        assert_eq!(
            TransitionVersion::new(i64::MAX as u64 + 1),
            Err(TransitionVersionError::ExceedsDatabaseInteger)
        );
        assert_eq!(TransitionVersion::new(1).unwrap().get(), 1);
    }

    #[test]
    fn new_outbox_event_respects_configured_body_limit() {
        let mut envelope = OutboxEnvelope {
            delivery_id: DeliveryId::new("delivery-1").unwrap(),
            job_id: JobId::new("job-1").unwrap(),
            transition_version: TransitionVersion::new(1).unwrap(),
            event_type: EventType::new("job.succeeded").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![1, 2],
        };
        let limits = OutboxLimits::new(2).unwrap();

        assert_eq!(limits.max_body_bytes(), 2);
        assert_eq!(limits.validate_new_event(&envelope), Ok(()));
        envelope.body.push(3);
        assert_eq!(
            limits.validate_new_event(&envelope),
            Err(OutboxLimitError::BodyTooLarge {
                bytes: 3,
                maximum: 2,
            })
        );
    }

    #[test]
    fn outbox_body_limit_must_be_positive_and_database_bounded() {
        assert_eq!(OutboxLimits::new(0), Err(OutboxLimitError::ZeroLimit));
        if usize::BITS > 63 {
            assert_eq!(
                OutboxLimits::new(usize::MAX),
                Err(OutboxLimitError::ExceedsDatabaseInteger)
            );
        }
    }

    #[test]
    fn publisher_is_object_safe_and_retries_the_same_delivery_id() {
        let publisher = FailOncePublisher {
            attempts: AtomicUsize::new(0),
        };
        let publisher: &dyn OutboxPublisher = &publisher;
        let envelope = OutboxEnvelope {
            delivery_id: DeliveryId::new("delivery-1").unwrap(),
            job_id: JobId::new("job-1").unwrap(),
            transition_version: TransitionVersion::new(1).unwrap(),
            event_type: EventType::new("job.succeeded").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![1, 2, 3],
        };

        let mut first = publisher.publish(&envelope);
        assert!(matches!(poll_once(&mut first), Poll::Ready(Err(_))));
        let mut second = publisher.publish(&envelope);
        assert_eq!(poll_once(&mut second), Poll::Ready(Ok(())));
        assert_eq!(envelope.delivery_id.as_str(), "delivery-1");
    }
}
