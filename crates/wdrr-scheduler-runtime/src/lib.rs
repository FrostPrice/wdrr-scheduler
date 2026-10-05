//! Orchestration of durable scheduler adapters.

mod outbox;

pub use outbox::{OutboxRunError, OutboxRunSettings, OutboxRunner};
