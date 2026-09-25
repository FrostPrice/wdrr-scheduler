use std::error::Error;
use std::fmt::{self, Display};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use crate::{EffectiveUserId, JobPayload, NewJob, PartitionKey, UserRateKey};

/// Positive relative share in a provider's WDRR ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Weight(NonZeroU32);

impl Weight {
    pub fn new(value: u32) -> Result<Self, ConfigError> {
        NonZeroU32::new(value)
            .map(Self)
            .ok_or(ConfigError::Zero("weight"))
    }

    pub fn get(self) -> u32 {
        self.0.get()
    }
}

/// Positive scheduling cost charged to the selected user's deficit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct JobCost(NonZeroU32);

impl JobCost {
    pub fn new(value: u32) -> Result<Self, ConfigError> {
        NonZeroU32::new(value)
            .map(Self)
            .ok_or(ConfigError::Zero("job cost"))
    }

    pub fn get(self) -> u32 {
        self.0.get()
    }
}

/// Credit added once per WDRR visit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Quantum(u64);

impl Quantum {
    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserRateScope {
    ProviderOnly,
    TenantGlobal,
    NamespaceGlobal,
}

impl UserRateScope {
    pub fn key(self, partition: &PartitionKey, user: &EffectiveUserId) -> UserRateKey {
        match self {
            Self::ProviderOnly => UserRateKey::Provider {
                partition: partition.clone(),
                user: user.clone(),
            },
            Self::TenantGlobal => UserRateKey::Tenant {
                namespace: partition.namespace.clone(),
                tenant: partition.tenant.clone(),
                user: user.clone(),
            },
            Self::NamespaceGlobal => UserRateKey::Namespace {
                namespace: partition.namespace.clone(),
                user: user.clone(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    Zero(&'static str),
    ExceedsDatabaseInteger(&'static str),
    DeficitTooSmall { required: u64, configured: u64 },
    WeightAboveMaximum { weight: u32, maximum: u32 },
    CostAboveMaximum { cost: u32, maximum: u32 },
    InlinePayloadTooLarge { bytes: usize, maximum: usize },
}

impl Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero(field) => write!(f, "{field} must be positive"),
            Self::ExceedsDatabaseInteger(field) => {
                write!(f, "{field} exceeds a PostgreSQL BIGINT")
            }
            Self::DeficitTooSmall {
                required,
                configured,
            } => write!(
                f,
                "maximum deficit {configured} is smaller than required {required}"
            ),
            Self::WeightAboveMaximum { weight, maximum } => {
                write!(f, "weight {weight} exceeds maximum {maximum}")
            }
            Self::CostAboveMaximum { cost, maximum } => {
                write!(f, "job cost {cost} exceeds maximum {maximum}")
            }
            Self::InlinePayloadTooLarge { bytes, maximum } => {
                write!(f, "inline payload has {bytes} bytes; maximum is {maximum}")
            }
        }
    }
}

impl Error for ConfigError {}

/// Structural WDRR bounds. Deployment-specific values are chosen in Milestone 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WdrConfig {
    base_quantum: NonZeroU32,
    max_weight: NonZeroU32,
    max_job_cost: NonZeroU32,
    max_deficit: NonZeroU64,
}

impl WdrConfig {
    pub fn new(
        base_quantum: u32,
        max_weight: u32,
        max_job_cost: u32,
        max_deficit: u64,
    ) -> Result<Self, ConfigError> {
        let base_quantum =
            NonZeroU32::new(base_quantum).ok_or(ConfigError::Zero("base quantum"))?;
        let max_weight = NonZeroU32::new(max_weight).ok_or(ConfigError::Zero("maximum weight"))?;
        let max_job_cost =
            NonZeroU32::new(max_job_cost).ok_or(ConfigError::Zero("maximum job cost"))?;
        let max_deficit =
            NonZeroU64::new(max_deficit).ok_or(ConfigError::Zero("maximum deficit"))?;

        if max_deficit.get() > i64::MAX as u64 {
            return Err(ConfigError::ExceedsDatabaseInteger("maximum deficit"));
        }

        let largest_quantum = u64::from(base_quantum.get()) * u64::from(max_weight.get());
        let required = largest_quantum.max(u64::from(max_job_cost.get()));
        if max_deficit.get() < required {
            return Err(ConfigError::DeficitTooSmall {
                required,
                configured: max_deficit.get(),
            });
        }

        Ok(Self {
            base_quantum,
            max_weight,
            max_job_cost,
            max_deficit,
        })
    }

    pub fn quantum_for(self, weight: Weight) -> Result<Quantum, ConfigError> {
        if weight.get() > self.max_weight.get() {
            return Err(ConfigError::WeightAboveMaximum {
                weight: weight.get(),
                maximum: self.max_weight.get(),
            });
        }
        Ok(Quantum(
            u64::from(self.base_quantum.get()) * u64::from(weight.get()),
        ))
    }

    pub fn validate_cost(self, cost: JobCost) -> Result<(), ConfigError> {
        if cost.get() > self.max_job_cost.get() {
            return Err(ConfigError::CostAboveMaximum {
                cost: cost.get(),
                maximum: self.max_job_cost.get(),
            });
        }
        Ok(())
    }

    pub fn max_deficit(self) -> u64 {
        self.max_deficit.get()
    }

    pub fn base_quantum(self) -> u32 {
        self.base_quantum.get()
    }

    pub fn max_weight(self) -> u32 {
        self.max_weight.get()
    }

    pub fn max_job_cost(self) -> u32 {
        self.max_job_cost.get()
    }
}

/// Initial core configuration; provider rates and lifecycle policy come later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerConfig {
    pub wdr: WdrConfig,
    pub user_rate_scope: UserRateScope,
    max_inline_payload_bytes: NonZeroUsize,
}

impl SchedulerConfig {
    pub fn new(
        wdr: WdrConfig,
        user_rate_scope: UserRateScope,
        max_inline_payload_bytes: usize,
    ) -> Result<Self, ConfigError> {
        let max_inline_payload_bytes = NonZeroUsize::new(max_inline_payload_bytes)
            .ok_or(ConfigError::Zero("maximum inline payload bytes"))?;
        if max_inline_payload_bytes.get() > i64::MAX as usize {
            return Err(ConfigError::ExceedsDatabaseInteger(
                "maximum inline payload bytes",
            ));
        }
        Ok(Self {
            wdr,
            user_rate_scope,
            max_inline_payload_bytes,
        })
    }

    pub fn validate_inline_payload_size(self, bytes: usize) -> Result<(), ConfigError> {
        if bytes > self.max_inline_payload_bytes.get() {
            return Err(ConfigError::InlinePayloadTooLarge {
                bytes,
                maximum: self.max_inline_payload_bytes.get(),
            });
        }
        Ok(())
    }

    pub fn max_inline_payload_bytes(self) -> usize {
        self.max_inline_payload_bytes.get()
    }

    /// Checks admission bounds that do not depend on PostgreSQL server time or state.
    pub fn validate_job(self, job: &NewJob) -> Result<(), ConfigError> {
        self.wdr.validate_cost(job.cost)?;
        if let JobPayload::Inline { bytes, .. } = &job.payload {
            self.validate_inline_payload_size(bytes.len())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ApplicationReferenceId, JobId, NamespaceId, ProviderId, TenantId};
    use std::num::NonZeroU16;
    use std::time::SystemTime;

    fn partition(tenant: &str, provider: &str) -> PartitionKey {
        PartitionKey::new(
            NamespaceId::new("example").unwrap(),
            TenantId::new(tenant).unwrap(),
            ProviderId::new(provider).unwrap(),
        )
    }

    #[test]
    fn user_rate_scope_changes_only_the_intended_dimensions() {
        let user = EffectiveUserId::new("user-1").unwrap();
        let a = partition("tenant-1", "provider-a");
        let b = partition("tenant-1", "provider-b");
        let other_tenant = partition("tenant-2", "provider-b");

        assert_ne!(
            UserRateScope::ProviderOnly.key(&a, &user),
            UserRateScope::ProviderOnly.key(&b, &user)
        );
        assert_eq!(
            UserRateScope::TenantGlobal.key(&a, &user),
            UserRateScope::TenantGlobal.key(&b, &user)
        );
        assert_ne!(
            UserRateScope::TenantGlobal.key(&a, &user),
            UserRateScope::TenantGlobal.key(&other_tenant, &user)
        );
        assert_eq!(
            UserRateScope::NamespaceGlobal.key(&a, &user),
            UserRateScope::NamespaceGlobal.key(&other_tenant, &user)
        );
    }

    #[test]
    fn configuration_guarantees_every_admitted_cost_can_accumulate() {
        assert_eq!(
            WdrConfig::new(2, 3, 7, 6),
            Err(ConfigError::DeficitTooSmall {
                required: 7,
                configured: 6,
            })
        );
        let config = WdrConfig::new(2, 3, 7, 7).unwrap();
        assert_eq!(
            config.quantum_for(Weight::new(3).unwrap()).unwrap().get(),
            6
        );
        assert_eq!(config.max_deficit(), 7);
        assert_eq!(config.validate_cost(JobCost::new(7).unwrap()), Ok(()));
        assert_eq!(
            config.validate_cost(JobCost::new(8).unwrap()),
            Err(ConfigError::CostAboveMaximum {
                cost: 8,
                maximum: 7,
            })
        );
    }

    #[test]
    fn zero_and_overflowing_limits_are_rejected() {
        assert_eq!(Weight::new(0), Err(ConfigError::Zero("weight")));
        assert_eq!(JobCost::new(0), Err(ConfigError::Zero("job cost")));
        assert_eq!(
            WdrConfig::new(1, 1, 1, (i64::MAX as u64) + 1),
            Err(ConfigError::ExceedsDatabaseInteger("maximum deficit"))
        );
    }

    #[test]
    fn admission_validation_checks_cost_and_inline_payload_bounds() {
        let config = SchedulerConfig::new(
            WdrConfig::new(1, 2, 3, 3).unwrap(),
            UserRateScope::TenantGlobal,
            4,
        )
        .unwrap();
        let mut job = NewJob {
            id: JobId::new("job-1").unwrap(),
            partition: partition("tenant-1", "provider-a"),
            effective_user: EffectiveUserId::new("user-1").unwrap(),
            original_user: None,
            application_reference: ApplicationReferenceId::new("request-1").unwrap(),
            cost: JobCost::new(3).unwrap(),
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![1, 2, 3, 4],
            },
            expires_at: SystemTime::UNIX_EPOCH,
        };

        assert_eq!(config.validate_job(&job), Ok(()));
        job.cost = JobCost::new(4).unwrap();
        assert_eq!(
            config.validate_job(&job),
            Err(ConfigError::CostAboveMaximum {
                cost: 4,
                maximum: 3,
            })
        );
        job.cost = JobCost::new(3).unwrap();
        job.payload = JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![0; 5],
        };
        assert_eq!(
            config.validate_job(&job),
            Err(ConfigError::InlinePayloadTooLarge {
                bytes: 5,
                maximum: 4,
            })
        );
    }
}
