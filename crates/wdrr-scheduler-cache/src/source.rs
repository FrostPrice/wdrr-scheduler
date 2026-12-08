use crate::{ProjectionKey, ProjectionValue};
use std::sync::Arc;
use wdrr_scheduler_core::*;

/// Application-authorized source of one exact bounded projection. Production
/// composition uses PostgreSQL-backed inspection; this port cannot mutate jobs.
pub trait ProjectionSource: Send + Sync {
    fn load<'a>(&'a self, key: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>>;
}
/// Independent read families, each with its own snapshot. No database/client
/// dependency is required here; applications supply authoritative adapters.
#[derive(Clone)]
pub struct ProjectionRepositories {
    pub provider_rate: Arc<dyn ProviderRateInspectionRepository>,
    pub user_rate: Arc<dyn UserRateInspectionRepository>,
    pub provider_concurrency: Arc<dyn ProviderConcurrencyInspectionRepository>,
    pub unstarted_capacity: Arc<dyn UnstartedCapacityInspectionRepository>,
    pub health: Arc<dyn PartitionHealthInspectionRepository>,
    pub queues: Arc<dyn ActiveQueueInspectionRepository>,
    pub wake: Arc<dyn PartitionWakeInspectionRepository>,
}
impl ProjectionSource for ProjectionRepositories {
    fn load<'a>(&'a self, key: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>> {
        Box::pin(async move {
            let value = match key {
                ProjectionKey::ProviderRate(k) => self
                    .provider_rate
                    .provider_rate(k)
                    .await?
                    .map(ProjectionValue::ProviderRate),
                ProjectionKey::UserRate(k) => self
                    .user_rate
                    .user_rate(k)
                    .await?
                    .map(ProjectionValue::UserRate),
                ProjectionKey::ProviderConcurrency(k) => self
                    .provider_concurrency
                    .provider_concurrency(k)
                    .await?
                    .map(ProjectionValue::ProviderConcurrency),
                ProjectionKey::UnstartedCapacity(k) => self
                    .unstarted_capacity
                    .unstarted_capacity(k)
                    .await?
                    .map(ProjectionValue::UnstartedCapacity),
                ProjectionKey::PartitionHealth(k) => self
                    .health
                    .partition_health(k)
                    .await?
                    .map(|v| ProjectionValue::PartitionHealth(Box::new(v))),
                ProjectionKey::ActiveQueues { partition, page } => self
                    .queues
                    .active_queues(partition, page)
                    .await?
                    .map(ProjectionValue::ActiveQueues),
                ProjectionKey::Wake { partition, limit } => self
                    .wake
                    .partition_wake_hint(partition, *limit)
                    .await?
                    .map(ProjectionValue::Wake),
            };
            if let Some(v) = &value {
                v.validate_for(key)?;
            }
            Ok(value)
        })
    }
}
