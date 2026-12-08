//! Partition operations and adapters.

mod dispatch;
mod pool;
mod runner;
mod wake_hints;

pub use dispatch::{DispatchError, DispatchOutcome, PartitionDispatch};
pub use pool::{PartitionPool, PartitionPoolError};
pub use runner::{LeaseTokenSource, PartitionRunError, PartitionRunSettings, PartitionRunner};
pub use wake_hints::PartitionWakeHints;
