//! Stable outbox delivery IDs shared by terminal transitions.

use sha2::{Digest, Sha256};
use wdrr_scheduler_core::DeliveryId;

pub(crate) fn delivery_id(job_id: &str, version: i64) -> Option<DeliveryId> {
    let mut hash = Sha256::new();
    hash.update(b"wdrr/outbox/v1\0");
    hash.update(u16::try_from(job_id.len()).ok()?.to_be_bytes());
    hash.update(job_id.as_bytes());
    hash.update(version.to_be_bytes());
    DeliveryId::new(format!("wdrr-{:x}", hash.finalize())).ok()
}
