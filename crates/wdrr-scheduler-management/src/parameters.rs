//! Path types are used by both extraction and OpenAPI parameter generation.
use serde::Deserialize;
use utoipa::IntoParams;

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
