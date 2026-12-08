//! Transport-only DTOs, grouped by management capability.
//! Serde and Utoipa describe the same serialized shapes.

mod error;
mod jobs;
mod outbox;
mod partition;
mod policy;
mod reconciliation;

pub(crate) use error::*;
pub(crate) use jobs::*;
pub(crate) use outbox::*;
pub(crate) use partition::*;
pub(crate) use policy::*;
pub(crate) use reconciliation::*;
