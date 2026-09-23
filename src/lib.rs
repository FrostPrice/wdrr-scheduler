//! Shared contracts for a durable weighted deficit round-robin scheduler.
//!
//! This crate currently contains the Milestone 1 foundation. It does not yet
//! admit, persist, claim, or execute jobs.

mod identifiers;

pub use identifiers::{
    ApplicationReferenceId, EffectiveUserId, ErrorCode, IdentifierError, JobId, LeaseToken,
    MAX_IDENTIFIER_BYTES, NamespaceId, OriginalUserId, PartitionKey, PayloadReferenceId,
    ProviderId, TenantId, UserRateKey, WorkerId,
};
