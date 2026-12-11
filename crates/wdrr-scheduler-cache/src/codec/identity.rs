use super::CacheCodecError;
use crate::ProjectionKey;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use wdrr_scheduler_core::{PartitionKey, UserRateKey};

/// Fixed-length identity separated by deployment, family, exact scope and budget.
/// Key hashing hides raw identifiers from key names, not from authorized data reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProjectionIdentity(String);
impl ProjectionIdentity {
    pub fn new(deployment_namespace: &str, key: &ProjectionKey) -> Result<Self, CacheCodecError> {
        validate_namespace(deployment_namespace)?;
        let key = serde_json::to_vec(&canonical(key)).map_err(|_| CacheCodecError::Malformed)?;
        Ok(Self(format!(
            "wdrr-cache:v1:{:x}:{:x}",
            Sha256::digest(deployment_namespace.as_bytes()),
            Sha256::digest(key)
        )))
    }
    pub fn storage_key(&self) -> &str {
        &self.0
    }
}
fn partition(k: &PartitionKey) -> Value {
    json!([k.namespace.as_str(), k.tenant.as_str(), k.provider.as_str()])
}
fn canonical(key: &ProjectionKey) -> Value {
    // Arrays preserve component boundaries and order independently of JSON map
    // feature flags. IDs remain opaque UTF-8; no separator parsing or normalization.
    match key {
        ProjectionKey::ProviderRate(k) => json!(["v1", "provider_rate", partition(k)]),
        ProjectionKey::ProviderConcurrency(k) => {
            json!(["v1", "provider_concurrency", partition(k)])
        }
        ProjectionKey::UnstartedCapacity(k) => json!(["v1", "unstarted_capacity", partition(k)]),
        ProjectionKey::PartitionHealth(k) => json!(["v1", "partition_health", partition(k)]),
        ProjectionKey::UserRate(k) => match k {
            UserRateKey::Provider { partition: k, user } => {
                json!(["v1", "user_rate", "provider", partition(k), user.as_str()])
            }
            UserRateKey::Tenant {
                namespace,
                tenant,
                user,
            } => json!([
                "v1",
                "user_rate",
                "tenant",
                namespace.as_str(),
                tenant.as_str(),
                user.as_str()
            ]),
            UserRateKey::Namespace { namespace, user } => json!([
                "v1",
                "user_rate",
                "namespace",
                namespace.as_str(),
                user.as_str()
            ]),
        },
        ProjectionKey::ActiveQueues { partition: k, page } if page.user_match().is_some() => {
            json!([
                "v1",
                "active_queues_filtered",
                partition(k),
                page.after_ring_position().map(|n| n.to_string()),
                page.limit(),
                page.user_match().map(|value| value.as_str())
            ])
        }
        ProjectionKey::ActiveQueues { partition: k, page } => json!([
            "v1",
            "active_queues",
            partition(k),
            page.after_ring_position().map(|n| n.to_string()),
            page.limit()
        ]),
        ProjectionKey::Wake {
            partition: k,
            limit,
        } => json!(["v1", "wake", partition(k), limit.get()]),
    }
}

pub(super) fn validate_namespace(namespace: &str) -> Result<(), CacheCodecError> {
    if namespace.is_empty() || namespace.len() > 255 || namespace.contains('\0') {
        Err(CacheCodecError::InvalidNamespace)
    } else {
        Ok(())
    }
}
