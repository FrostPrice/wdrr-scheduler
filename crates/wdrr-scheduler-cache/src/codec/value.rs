//! Version-one remote field definitions; core remains serialization-independent.
use super::{Object, scalars::*};
use crate::ProjectionValue;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    num::NonZeroU32,
    time::{Duration, SystemTime},
};
use wdrr_scheduler_core::*;

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionKey", deny_unknown_fields)]
struct PartitionKeyWire {
    #[serde(with = "identifier")]
    namespace: NamespaceId,
    #[serde(with = "identifier")]
    tenant: TenantId,
    #[serde(with = "identifier")]
    provider: ProviderId,
}
object_record!(PartitionKeyWire, PartitionKey);

#[derive(Serialize, Deserialize)]
#[serde(remote = "ProviderRateSnapshot", deny_unknown_fields)]
struct ProviderRateSnapshotWire {
    #[serde(with = "interval")]
    rate: ProviderRateLimit,
    #[serde(with = "number")]
    version: u64,
    #[serde(with = "optional_time")]
    last_authorized_start_at: Option<SystemTime>,
    #[serde(with = "optional_time")]
    next_slot_at: Option<SystemTime>,
}
object_record!(ProviderRateSnapshotWire, ProviderRateSnapshot);

#[derive(Serialize, Deserialize)]
#[serde(remote = "UserRateSnapshot", deny_unknown_fields)]
struct UserRateSnapshotWire {
    #[serde(with = "interval")]
    rate: UserRateLimit,
    #[serde(with = "number")]
    version: u64,
    #[serde(with = "optional_time")]
    last_authorized_start_at: Option<SystemTime>,
    #[serde(with = "optional_time")]
    next_slot_at: Option<SystemTime>,
}
object_record!(UserRateSnapshotWire, UserRateSnapshot);

#[derive(Serialize, Deserialize)]
#[serde(remote = "ProviderConcurrencySnapshot", deny_unknown_fields)]
struct ProviderConcurrencySnapshotWire {
    max_in_flight: NonZeroU32,
    max_unstarted: NonZeroU32,
    in_flight: u32,
    unstarted: u32,
    #[serde(with = "number")]
    version: u64,
}
object_record!(ProviderConcurrencySnapshotWire, ProviderConcurrencySnapshot);

#[derive(Serialize, Deserialize)]
#[serde(remote = "UnstartedCapacitySnapshot", deny_unknown_fields)]
struct UnstartedCapacitySnapshotWire {
    max_unstarted: NonZeroU32,
    max_in_flight: NonZeroU32,
    unstarted: u32,
    in_flight: u32,
    #[serde(with = "number")]
    version: u64,
}
object_record!(UnstartedCapacitySnapshotWire, UnstartedCapacitySnapshot);

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionSummary", deny_unknown_fields)]
struct PartitionSummaryWire {
    #[serde(with = "Object::<PartitionKeyWire>")]
    key: PartitionKey,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_identifier"
    )]
    display_alias: Option<DisplayAlias>,
    #[serde(with = "PartitionModeWire")]
    mode: PartitionMode,
    #[serde(with = "UserRateScopeWire")]
    user_rate_scope: UserRateScope,
    #[serde(with = "number")]
    pending_count: u64,
    #[serde(with = "number")]
    max_pending: u64,
    #[serde(with = "number")]
    max_user_pending: u64,
    in_flight: u32,
    max_in_flight: u32,
    unstarted: u32,
    max_unstarted: u32,
    #[serde(with = "optional_fence")]
    coordinator_fence: Option<SchedulerFence>,
    #[serde(with = "optional_time")]
    coordinator_expires_at: Option<SystemTime>,
}
object_record!(PartitionSummaryWire, PartitionSummary);

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionHealth", deny_unknown_fields)]
struct PartitionHealthWire {
    #[serde(with = "Object::<PartitionSummaryWire>")]
    partition: PartitionSummary,
    #[serde(with = "time")]
    observed_at: SystemTime,
    #[serde(with = "optional_identifier")]
    coordinator_owner: Option<CoordinatorId>,
    #[serde(with = "CoordinatorStatusWire")]
    coordinator_status: CoordinatorStatus,
    #[serde(with = "interval_duration")]
    provider_start_interval: Duration,
    #[serde(with = "optional_time")]
    provider_next_slot_at: Option<SystemTime>,
    #[serde(with = "number")]
    provider_rate_version: u64,
    #[serde(with = "number")]
    provider_concurrency_version: u64,
    #[serde(with = "number")]
    unstarted_capacity_version: u64,
    #[serde(with = "blockers")]
    dispatch_blockers: Vec<PartitionDispatchBlock>,
}
object_record!(PartitionHealthWire, PartitionHealth);

#[derive(Serialize, Deserialize)]
#[serde(remote = "HeadJobSummary", deny_unknown_fields)]
struct HeadJobSummaryWire {
    #[serde(with = "identifier")]
    id: JobId,
    #[serde(with = "number")]
    sequence: u64,
    #[serde(with = "positive")]
    cost: JobCost,
    #[serde(with = "StoredJobStateWire")]
    state: StoredJobState,
    #[serde(with = "time")]
    ready_at: SystemTime,
    #[serde(with = "time")]
    expires_at: SystemTime,
}
object_record!(HeadJobSummaryWire, HeadJobSummary);

#[derive(Serialize, Deserialize)]
#[serde(remote = "UserQueueSummary", deny_unknown_fields)]
struct UserQueueSummaryWire {
    #[serde(with = "Object::<PartitionKeyWire>")]
    partition: PartitionKey,
    #[serde(with = "identifier")]
    effective_user: EffectiveUserId,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_identifier"
    )]
    display_alias: Option<DisplayAlias>,
    #[serde(with = "number")]
    ring_position: u64,
    #[serde(with = "positive")]
    weight: Weight,
    #[serde(with = "number")]
    deficit: u64,
    visit_funded: bool,
    #[serde(with = "number")]
    pending_count: u64,
    held: bool,
    #[serde(with = "head")]
    head: Option<HeadJobSummary>,
}
object_record!(UserQueueSummaryWire, UserQueueSummary);

#[derive(Serialize, Deserialize)]
#[serde(remote = "ActiveQueueSnapshot", deny_unknown_fields)]
struct ActiveQueueSnapshotWire {
    #[serde(with = "time")]
    observed_at: SystemTime,
    #[serde(with = "queues")]
    queues: Vec<UserQueueSummary>,
    #[serde(with = "optional_number")]
    next_after_ring_position: Option<u64>,
}
object_record!(ActiveQueueSnapshotWire, ActiveQueueSnapshot);

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionWakeHint", deny_unknown_fields)]
struct PartitionWakeHintWire {
    #[serde(with = "time")]
    observed_at: SystemTime,
    sampled_count: u16,
    complete: bool,
    #[serde(with = "optional_time")]
    next_timed_opportunity_at: Option<SystemTime>,
}
object_record!(PartitionWakeHintWire, PartitionWakeHint);

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionMode", rename_all = "snake_case")]
enum PartitionModeWire {
    Active,
    Paused,
    Draining,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "UserRateScope", rename_all = "snake_case")]
enum UserRateScopeWire {
    #[serde(rename = "provider")]
    ProviderOnly,
    #[serde(rename = "tenant")]
    TenantGlobal,
    #[serde(rename = "namespace")]
    NamespaceGlobal,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "CoordinatorStatus", rename_all = "snake_case")]
enum CoordinatorStatusWire {
    Unowned,
    Live,
    Expired,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "PartitionDispatchBlock", rename_all = "snake_case")]
enum PartitionDispatchBlockWire {
    Paused,
    NoPendingWork,
    ProviderConcurrency,
    UnstartedCapacity,
    ProviderRate,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "StoredJobState", rename_all = "snake_case")]
enum StoredJobStateWire {
    Pending,
    Leased,
    RetryWait,
    Succeeded,
    Failed,
    Expired,
    Cancelled,
    Sidelined,
}

#[derive(Serialize, Deserialize)]
struct Head(#[serde(with = "Object::<HeadJobSummaryWire>")] HeadJobSummary);
mod head {
    use super::*;
    pub fn serialize<S: Serializer>(
        value: &Option<HeadJobSummary>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        value.as_ref().map(|v| Head(v.clone())).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<HeadJobSummary>, D::Error> {
        Ok(Option::<Head>::deserialize(d)?.map(|v| v.0))
    }
}

#[derive(Serialize, Deserialize)]
struct Queue(#[serde(with = "Object::<UserQueueSummaryWire>")] UserQueueSummary);
mod queues {
    use super::*;
    pub fn serialize<S: Serializer>(value: &[UserQueueSummary], s: S) -> Result<S::Ok, S::Error> {
        value
            .iter()
            .map(|v| Queue(v.clone()))
            .collect::<Vec<_>>()
            .serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<UserQueueSummary>, D::Error> {
        Ok(Vec::<Queue>::deserialize(d)?
            .into_iter()
            .map(|v| v.0)
            .collect())
    }
}

#[derive(Serialize, Deserialize)]
struct Blocker(#[serde(with = "PartitionDispatchBlockWire")] PartitionDispatchBlock);
mod blockers {
    use super::*;
    pub fn serialize<S: Serializer>(
        value: &[PartitionDispatchBlock],
        s: S,
    ) -> Result<S::Ok, S::Error> {
        value
            .iter()
            .map(|v| Blocker(*v))
            .collect::<Vec<_>>()
            .serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Vec<PartitionDispatchBlock>, D::Error> {
        Ok(Vec::<Blocker>::deserialize(d)?
            .into_iter()
            .map(|v| v.0)
            .collect())
    }
}

mod health {
    use super::*;
    pub fn serialize<S: Serializer>(v: &PartitionHealth, s: S) -> Result<S::Ok, S::Error> {
        Object::<PartitionHealthWire>::serialize(v, s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Box<PartitionHealth>, D::Error> {
        Object::<PartitionHealthWire>::deserialize(d).map(Box::new)
    }
}
#[derive(Serialize, Deserialize)]
pub(super) struct ProviderRatePayload(
    #[serde(with = "Object::<ProviderRateSnapshotWire>")] ProviderRateSnapshot,
);
#[derive(Serialize, Deserialize)]
pub(super) struct UserRatePayload(
    #[serde(with = "Object::<UserRateSnapshotWire>")] UserRateSnapshot,
);
#[derive(Serialize, Deserialize)]
pub(super) struct ProviderConcurrencyPayload(
    #[serde(with = "Object::<ProviderConcurrencySnapshotWire>")] ProviderConcurrencySnapshot,
);
#[derive(Serialize, Deserialize)]
pub(super) struct UnstartedCapacityPayload(
    #[serde(with = "Object::<UnstartedCapacitySnapshotWire>")] UnstartedCapacitySnapshot,
);
#[derive(Serialize, Deserialize)]
pub(super) struct PartitionHealthPayload(#[serde(with = "health")] Box<PartitionHealth>);
#[derive(Serialize, Deserialize)]
pub(super) struct ActiveQueuesPayload(
    #[serde(with = "Object::<ActiveQueueSnapshotWire>")] ActiveQueueSnapshot,
);
#[derive(Serialize, Deserialize)]
pub(super) struct WakePayload(#[serde(with = "Object::<PartitionWakeHintWire>")] PartitionWakeHint);
#[derive(Serialize, Deserialize)]
#[serde(
    tag = "family",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum WireValue {
    ProviderRate(ProviderRatePayload),
    UserRate(UserRatePayload),
    ProviderConcurrency(ProviderConcurrencyPayload),
    UnstartedCapacity(UnstartedCapacityPayload),
    PartitionHealth(PartitionHealthPayload),
    ActiveQueues(ActiveQueuesPayload),
    Wake(WakePayload),
}
impl From<ProjectionValue> for WireValue {
    fn from(v: ProjectionValue) -> Self {
        match v {
            ProjectionValue::ProviderRate(v) => Self::ProviderRate(ProviderRatePayload(v)),
            ProjectionValue::UserRate(v) => Self::UserRate(UserRatePayload(v)),
            ProjectionValue::ProviderConcurrency(v) => {
                Self::ProviderConcurrency(ProviderConcurrencyPayload(v))
            }
            ProjectionValue::UnstartedCapacity(v) => {
                Self::UnstartedCapacity(UnstartedCapacityPayload(v))
            }
            ProjectionValue::PartitionHealth(v) => Self::PartitionHealth(PartitionHealthPayload(v)),
            ProjectionValue::ActiveQueues(v) => Self::ActiveQueues(ActiveQueuesPayload(v)),
            ProjectionValue::Wake(v) => Self::Wake(WakePayload(v)),
        }
    }
}
impl From<WireValue> for ProjectionValue {
    fn from(v: WireValue) -> Self {
        match v {
            WireValue::ProviderRate(v) => Self::ProviderRate(v.0),
            WireValue::UserRate(v) => Self::UserRate(v.0),
            WireValue::ProviderConcurrency(v) => Self::ProviderConcurrency(v.0),
            WireValue::UnstartedCapacity(v) => Self::UnstartedCapacity(v.0),
            WireValue::PartitionHealth(v) => Self::PartitionHealth(v.0),
            WireValue::ActiveQueues(v) => Self::ActiveQueues(v.0),
            WireValue::Wake(v) => Self::Wake(v.0),
        }
    }
}
