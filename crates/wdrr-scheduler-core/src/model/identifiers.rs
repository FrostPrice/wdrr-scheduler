use std::error::Error;
use std::fmt::{self, Display};

/// Maximum UTF-8 byte length for an opaque identifier in the core API.
pub const MAX_IDENTIFIER_BYTES: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentifierError {
    Empty,
    TooLong,
    ContainsNul,
}

impl Display for IdentifierError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("identifier must not be empty"),
            Self::TooLong => write!(f, "identifier exceeds {MAX_IDENTIFIER_BYTES} UTF-8 bytes"),
            Self::ContainsNul => f.write_str("identifier must not contain a NUL byte"),
        }
    }
}

impl Error for IdentifierError {}

fn validate_identifier(value: &str) -> Result<(), IdentifierError> {
    if value.is_empty() {
        return Err(IdentifierError::Empty);
    }
    if value.len() > MAX_IDENTIFIER_BYTES {
        return Err(IdentifierError::TooLong);
    }
    if value.contains('\0') {
        return Err(IdentifierError::ContainsNul);
    }
    Ok(())
}

macro_rules! define_identifier {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
                let value = value.into();
                validate_identifier(&value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdentifierError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdentifierError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }
    };
}

define_identifier!(NamespaceId);
define_identifier!(TenantId);
define_identifier!(ProviderId);
// Display metadata for a provider partition or effective-user queue.
define_identifier!(DisplayAlias);
define_identifier!(EffectiveUserId);
define_identifier!(OriginalUserId);
define_identifier!(JobId);
define_identifier!(WorkerId);
define_identifier!(ActorId);
define_identifier!(CoordinatorId);
define_identifier!(LeaseToken);
define_identifier!(ApplicationReferenceId);
define_identifier!(PayloadReferenceId);
define_identifier!(ErrorCode);
define_identifier!(DeliveryId);
define_identifier!(EventType);
// Logical reporting identities, never endpoint URLs or credential proof.
define_identifier!(AuditSourceId);
define_identifier!(AuditDestinationId);
// Opaque keyset ID shared by terminal-job and published-delivery maintenance.
define_identifier!(RetentionRecordId);

/// The strict WDRR fairness domain. No replica or worker identity belongs in it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionKey {
    pub namespace: NamespaceId,
    pub tenant: TenantId,
    pub provider: ProviderId,
}

impl PartitionKey {
    pub fn new(namespace: NamespaceId, tenant: TenantId, provider: ProviderId) -> Self {
        Self {
            namespace,
            tenant,
            provider,
        }
    }
}

/// A typed key for the configured user rate scope.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum UserRateKey {
    Provider {
        partition: PartitionKey,
        user: EffectiveUserId,
    },
    Tenant {
        namespace: NamespaceId,
        tenant: TenantId,
        user: EffectiveUserId,
    },
    Namespace {
        namespace: NamespaceId,
        user: EffectiveUserId,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_reject_values_that_cannot_be_stored_as_bounded_text() {
        assert_eq!(JobId::new("").unwrap_err(), IdentifierError::Empty);
        assert_eq!(
            JobId::new("a\0b").unwrap_err(),
            IdentifierError::ContainsNul
        );
        assert_eq!(
            JobId::new("x".repeat(256)).unwrap_err(),
            IdentifierError::TooLong
        );
        assert_eq!(JobId::new("x".repeat(255)).unwrap().as_str().len(), 255);
    }

    #[test]
    fn length_limit_counts_utf8_bytes() {
        assert_eq!(
            ProviderId::new("é".repeat(128)).unwrap_err(),
            IdentifierError::TooLong
        );
    }
}
