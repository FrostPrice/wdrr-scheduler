use crate::{
    DeliveryInspectionPage, DeliverySummary, EffectiveUserId, InspectionFuture, JobId, JobSummary,
    PartitionKey, TransitionVersion,
};

/// Identity predicates applied in the read statement, not after metadata is read.
/// Applications authorize this exact target before invoking the repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobInspectionScope {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub job_id: JobId,
}

/// One scoped delivery statement snapshot. A missing continuation ends this
/// snapshot; later publication or new deliveries may change a subsequent pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobDeliverySnapshot {
    pub deliveries: Vec<DeliverySummary>,
    /// Last returned version only when a bounded lookahead delivery exists.
    pub next_after_transition_version: Option<TransitionVersion>,
}

/// Read-only lifecycle and delivery metadata without payloads or mutation tokens.
/// Missing jobs and mismatched scopes both return None. An existing job without
/// matching deliveries returns Some with an empty delivery snapshot. The scope
/// witness and page must share one statement snapshot; no preliminary global
/// job lookup or application-side ownership filtering is sufficient.
pub trait ScopedJobInspectionRepository: Send + Sync {
    fn scoped_job<'a>(
        &'a self,
        scope: &'a JobInspectionScope,
    ) -> InspectionFuture<'a, Option<JobSummary>>;
    fn scoped_job_deliveries<'a>(
        &'a self,
        scope: &'a JobInspectionScope,
        page: &'a DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Option<JobDeliverySnapshot>>;
}
