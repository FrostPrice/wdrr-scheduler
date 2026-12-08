use crate::{ActorId, EffectiveUserId, ErrorCode, PartitionKey, PolicyControlFuture, Weight};

pub struct QueueWeightCommand {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub weight: Weight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueWeightOutcome {
    Changed { previous: Weight, current: Weight },
    AlreadyInRequestedState,
    ExceedsMaximum { maximum: Weight },
    NotFound,
}

/// Changes one queue's weight within the partition maximum. Existing deficit,
/// funded visit, FIFO, leases, and rate slots are retained; the new weight
/// determines the quantum at the next unfunded eligible visit.
pub trait QueueWeightRepository: Send + Sync {
    fn set_weight<'a>(
        &'a self,
        command: &'a QueueWeightCommand,
    ) -> PolicyControlFuture<'a, QueueWeightOutcome>;
}
