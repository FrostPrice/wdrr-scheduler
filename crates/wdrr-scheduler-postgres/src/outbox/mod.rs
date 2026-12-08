//! Outbox operations and adapters.

mod delivery;
mod dispatch;

pub(crate) use delivery::delivery_id;
pub use dispatch::{OutboxDispatchError, OutboxDispatchOutcome, PostgresOutboxDispatcher};
