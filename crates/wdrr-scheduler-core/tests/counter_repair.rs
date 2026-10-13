//! Public ports must be usable by application adapters without storage types.

use std::task::{Context, Poll, Waker};

use wdrr_scheduler_core::{
    ActorId, CounterRepairFuture, CounterRepairOutcome, ErrorCode, GlobalCapacityRepairCommand,
    GlobalCapacityRepairRepository, NamespaceId, PartitionCounterRepairCommand,
    PartitionCounterRepairRepository, PartitionCounterValues, PartitionKey, ProviderId,
    ReconciliationLimit, TenantId,
};

struct RepairAdapter;

impl PartitionCounterRepairRepository for RepairAdapter {
    fn repair_partition_counters<'a>(
        &'a self,
        _: &'a PartitionCounterRepairCommand,
    ) -> CounterRepairFuture<'a, PartitionCounterValues> {
        Box::pin(async { Ok(CounterRepairOutcome::Incomplete) })
    }
}

impl GlobalCapacityRepairRepository for RepairAdapter {
    fn repair_global_capacity<'a>(
        &'a self,
        _: &'a GlobalCapacityRepairCommand,
    ) -> CounterRepairFuture<'a, u64> {
        Box::pin(async { Ok(CounterRepairOutcome::ExceedsLimits) })
    }
}

#[test]
fn counter_repair_ports_are_object_safe_and_keep_refusals_explicit() {
    let partition = PartitionCounterRepairCommand {
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("counter-drift").unwrap(),
        limit: ReconciliationLimit::new(10).unwrap(),
    };
    let global = GlobalCapacityRepairCommand {
        actor: partition.actor.clone(),
        reason: partition.reason.clone(),
        limit: partition.limit,
    };
    let partition_port: &dyn PartitionCounterRepairRepository = &RepairAdapter;
    let global_port: &dyn GlobalCapacityRepairRepository = &RepairAdapter;
    let mut context = Context::from_waker(Waker::noop());
    assert_eq!(
        partition_port
            .repair_partition_counters(&partition)
            .as_mut()
            .poll(&mut context),
        Poll::Ready(Ok(CounterRepairOutcome::Incomplete))
    );
    assert_eq!(
        global_port
            .repair_global_capacity(&global)
            .as_mut()
            .poll(&mut context),
        Poll::Ready(Ok(CounterRepairOutcome::ExceedsLimits))
    );
}
