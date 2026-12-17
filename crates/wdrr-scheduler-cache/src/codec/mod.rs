mod identity;
pub use identity::ProjectionIdentity;
use std::{error::Error, fmt};

/// Sanitized format/validation failures; never includes cache data or keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheCodecError {
    InvalidNamespace,
    InvalidLimit,
    InvalidProjection,
    Oversized,
    Malformed,
    WrongIdentity,
    UnsupportedVersion,
}
impl fmt::Display for CacheCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidNamespace => "invalid cache deployment namespace",
            Self::InvalidLimit => "invalid cache entry byte limit",
            Self::InvalidProjection => "invalid cache projection",
            Self::Oversized => "cache entry exceeds byte limit",
            Self::Malformed => "malformed cache entry",
            Self::WrongIdentity => "cache entry identity mismatch",
            Self::UnsupportedVersion => "unsupported cache entry version",
        })
    }
}
impl Error for CacheCodecError {}

// Derived structs and adjacently tagged enums also accept positional
// sequences. Hand their visitors the original map so duplicate fields
// remain visible, including when data precedes the family tag.
struct Object<W>(std::marker::PhantomData<W>);

macro_rules! object_record {
    ($wire:ty, $target:ty) => {
        impl Object<$wire> {
            fn serialize<S: serde::Serializer>(value: &$target, s: S) -> Result<S::Ok, S::Error> {
                <$wire>::serialize(value, s)
            }

            fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<$target, D::Error> {
                d.deserialize_map(Self(std::marker::PhantomData))
            }
        }

        impl<'de> serde::de::Visitor<'de> for Object<$wire> {
            type Value = $target;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a cache record object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                <$wire>::deserialize(serde::de::value::MapAccessDeserializer::new(map))
            }
        }
    };
}

mod scalars;
mod value;
use crate::{ProjectionKey, ProjectionValue};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use value::WireValue;

/// Explicit serialized-byte budget, enforced before parsing and while encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheEntryLimit(usize);
impl CacheEntryLimit {
    pub const MAX_BYTES: usize = 1_048_576;
    pub fn new(bytes: usize) -> Result<Self, CacheCodecError> {
        if bytes == 0 || bytes > Self::MAX_BYTES {
            Err(CacheCodecError::InvalidLimit)
        } else {
            Ok(Self(bytes))
        }
    }
    pub fn get(self) -> usize {
        self.0
    }
}
/// Closed version-one envelopes. Decoding always revalidates the requested key.
///
/// ```
/// use std::time::SystemTime;
/// use wdrr_scheduler_cache::{CacheEntryLimit, ProjectionCodec, ProjectionKey, ProjectionValue};
/// use wdrr_scheduler_core::{EligibilityLimit, NamespaceId, PartitionKey,
///     PartitionWakeHint, ProviderId, TenantId};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let key = ProjectionKey::Wake {
///     partition: PartitionKey::new(NamespaceId::new("sample")?,
///         TenantId::new("tenant")?, ProviderId::new("provider")?),
///     limit: EligibilityLimit::new(10)?,
/// };
/// let value = ProjectionValue::Wake(PartitionWakeHint {
///     observed_at: SystemTime::UNIX_EPOCH, sampled_count: 0,
///     complete: true, next_timed_opportunity_at: None,
/// });
/// let codec = ProjectionCodec::new("deployment", CacheEntryLimit::new(4096)?)?;
/// let bytes = codec.encode(&key, &value)?;
/// assert_eq!(codec.decode(&key, &bytes)?, value);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ProjectionCodec {
    namespace: String,
    limit: CacheEntryLimit,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    schema: u16,
    identity: String,
    #[serde(with = "Object::<WireValue>")]
    value: WireValue,
}
object_record!(WireValue, WireValue);
object_record!(Envelope, Envelope);

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct Entry(#[serde(with = "Object::<Envelope>")] Envelope);

impl ProjectionCodec {
    pub fn new(
        deployment_namespace: &str,
        limit: CacheEntryLimit,
    ) -> Result<Self, CacheCodecError> {
        identity::validate_namespace(deployment_namespace)?;
        Ok(Self {
            namespace: deployment_namespace.into(),
            limit,
        })
    }
    pub fn identity(&self, key: &ProjectionKey) -> Result<ProjectionIdentity, CacheCodecError> {
        ProjectionIdentity::new(&self.namespace, key)
    }
    pub fn entry_limit(&self) -> CacheEntryLimit {
        self.limit
    }
    pub fn encode(
        &self,
        key: &ProjectionKey,
        value: &ProjectionValue,
    ) -> Result<Vec<u8>, CacheCodecError> {
        value
            .validate_for(key)
            .map_err(|_| CacheCodecError::InvalidProjection)?;
        let envelope = Entry(Envelope {
            schema: 1,
            identity: self.identity(key)?.storage_key().into(),
            value: value.clone().into(),
        });
        let mut writer = BoundedBytes {
            bytes: Vec::with_capacity(self.limit.get().min(4096)),
            limit: self.limit.get(),
            exceeded: false,
        };
        serde_json::to_writer(&mut writer, &envelope).map_err(|_| {
            if writer.exceeded {
                CacheCodecError::Oversized
            } else {
                CacheCodecError::Malformed
            }
        })?;
        Ok(writer.bytes)
    }
    pub fn decode(
        &self,
        key: &ProjectionKey,
        bytes: &[u8],
    ) -> Result<ProjectionValue, CacheCodecError> {
        if bytes.len() > self.limit.get() {
            return Err(CacheCodecError::Oversized);
        }
        let Entry(envelope) =
            serde_json::from_slice(bytes).map_err(|_| CacheCodecError::Malformed)?;
        if envelope.schema != 1 {
            return Err(CacheCodecError::UnsupportedVersion);
        }
        if envelope.identity != self.identity(key)?.storage_key() {
            return Err(CacheCodecError::WrongIdentity);
        }
        let value: ProjectionValue = envelope.value.into();
        value
            .validate_for(key)
            .map_err(|_| CacheCodecError::InvalidProjection)?;
        Ok(value)
    }
}
struct BoundedBytes {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}
impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("cache byte bound"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
