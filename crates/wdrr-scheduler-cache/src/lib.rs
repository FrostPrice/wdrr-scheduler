//! Non-authoritative read projection contracts and repository composition.
//!
//! Applications authorize the exact scope before reading projections. Values
//! never grant scheduling or execution authority. Storage, expiry and Redis
//! integration are being implemented under decision 0104.
mod projection;
mod source;
pub use projection::{CandidateHint, CandidateHints, ProjectionKey, ProjectionValue};
pub use source::{ProjectionRepositories, ProjectionSource};

mod codec;
pub use codec::{CacheCodecError, ProjectionIdentity};
