use std::{
    task::{Context, Poll, Waker},
    time::SystemTime,
};
use wdrr_scheduler_core::{
    EligibilityLimit, InspectionFuture, NamespaceId, PartitionKey, PartitionWakeHint,
    PartitionWakeInspectionRepository, ProviderId, TenantId,
};
struct Adapter;
impl PartitionWakeInspectionRepository for Adapter {
    fn partition_wake_hint<'a>(
        &'a self,
        _: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
        Box::pin(async move {
            Ok(Some(PartitionWakeHint {
                observed_at: SystemTime::UNIX_EPOCH,
                sampled_count: limit.get(),
                complete: false,
                next_timed_opportunity_at: None,
            }))
        })
    }
}
#[test]
fn object_safe_consumer_preserves_explicit_incomplete_advice() {
    let key = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    let source: &dyn PartitionWakeInspectionRepository = &Adapter;
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(Ok(Some(hint))) = source
        .partition_wake_hint(&key, EligibilityLimit::new(3).unwrap())
        .as_mut()
        .poll(&mut cx)
    else {
        panic!("expected bounded observation");
    };
    assert_eq!(hint.sampled_count, 3);
    assert!(!hint.complete);
    assert_eq!(hint.next_timed_opportunity_at, None);
}
