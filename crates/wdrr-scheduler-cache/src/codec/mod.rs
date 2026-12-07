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
