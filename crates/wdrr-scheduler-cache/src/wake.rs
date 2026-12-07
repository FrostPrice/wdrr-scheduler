use crate::{
    CacheReadError, MemoryProjectionCache, ProjectionKey, ProjectionRead, ProjectionRequest,
    ProjectionValue,
};
use std::sync::Arc;
use wdrr_scheduler_core::{
    EligibilityLimit, InspectionError, InspectionFuture, PartitionKey, PartitionWakeHint,
    PartitionWakeInspectionRepository,
};

/// Explicit cached advice for opt-in hint-enabled runners. No execution authority.
///
/// Original database timestamps are preserved. Stale advice can miss opportunities
/// or changed gates, so normal polling and fenced claim/start remain required.
/// The advisory core port omits provenance; `observation` retains it for callers.
/// Existing authenticated inspection constructors do not install this wrapper.
///
/// ```
/// use std::sync::Arc;
/// use wdrr_scheduler_cache::{CachedPartitionWakeRepository, MemoryProjectionCache};
/// use wdrr_scheduler_core::PartitionWakeInspectionRepository;
/// # fn compose(cache: Arc<MemoryProjectionCache>) {
/// let advice = CachedPartitionWakeRepository::new(cache);
/// let port: &dyn PartitionWakeInspectionRepository = &advice;
/// // Supply this port explicitly to runtime PartitionWakeHints.
/// # let _ = port;
/// # }
/// ```
#[derive(Clone)]
pub struct CachedPartitionWakeRepository {
    cache: Arc<MemoryProjectionCache>,
}
impl CachedPartitionWakeRepository {
    pub fn new(cache: Arc<MemoryProjectionCache>) -> Self {
        Self { cache }
    }
    pub async fn observation(
        &self,
        partition: &PartitionKey,
        limit: EligibilityLimit,
    ) -> Result<ProjectionRead, CacheReadError> {
        self.cache
            .read(&ProjectionRequest::new(ProjectionKey::Wake {
                partition: partition.clone(),
                limit,
            }))
            .await
    }
}
impl PartitionWakeInspectionRepository for CachedPartitionWakeRepository {
    fn partition_wake_hint<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
        Box::pin(async move {
            let read = self
                .observation(partition, limit)
                .await
                .map_err(|error| match error {
                    CacheReadError::Source(error) => error,
                    CacheReadError::SourceTimeout => InspectionError::Unavailable,
                    // This wrapper constructs only an unversioned exact wake request.
                    _ => InspectionError::InconsistentState,
                })?;
            match read.value {
                Some(ProjectionValue::Wake(hint)) => Ok(Some(hint)),
                None => Ok(None),
                _ => Err(InspectionError::InconsistentState),
            }
        })
    }
}
