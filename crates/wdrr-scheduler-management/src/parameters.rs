//! Path types are used by both extraction and OpenAPI parameter generation.
use serde::Deserialize;
use utoipa::IntoParams;

use crate::error::ApiError;

// URL form decoding can replace invalid UTF-8 with U+FFFD, and path decoding
// leaves malformed percent escapes literal. Neither preserves opaque IDs.
// Check only the encoding here. Axum still splits and decodes parameters.
pub(crate) fn validate_encoding(raw: &str) -> Result<(), ApiError> {
    if !raw.contains('%') {
        return Ok(());
    }
    let mut bytes = raw.bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .ok_or_else(ApiError::invalid)
            };
            decoded.push((digit()? * 16 + digit()?) as u8);
        } else {
            decoded.push(byte);
        }
    }
    std::str::from_utf8(&decoded).map_err(|_| ApiError::invalid())?;
    Ok(())
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
pub(crate) struct PartitionPath {
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub provider: String,
}
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
pub(crate) struct QueuePath {
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub provider: String,
    /// Resolved effective user, percent-encoded as one segment.
    #[param(min_length = 1, max_length = 255)]
    pub effective_user: String,
}
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
pub(crate) struct JobPath {
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Opaque identifier; its UTF-8 encoding must fit 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub provider: String,
    /// Resolved effective user, percent-encoded as one segment.
    #[param(min_length = 1, max_length = 255)]
    pub effective_user: String,
    /// Stable job ID, percent-encoded as one segment; UTF-8 at most 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub job_id: String,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
pub(crate) struct NamespaceUserRatePath {
    /// Opaque identifier; UTF-8 at most 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Resolved effective user, percent-encoded as one segment.
    #[param(min_length = 1, max_length = 255)]
    pub effective_user: String,
}
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
pub(crate) struct TenantUserRatePath {
    /// Opaque identifier; UTF-8 at most 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Opaque identifier; UTF-8 at most 255 bytes.
    #[param(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Resolved effective user, percent-encoded as one segment.
    #[param(min_length = 1, max_length = 255)]
    pub effective_user: String,
}
