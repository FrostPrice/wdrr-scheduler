use axum::http::{HeaderMap, header::AUTHORIZATION};
use std::{error::Error, fmt, future::Future, pin::Pin};
use wdrr_scheduler_core::{ActorId, EffectiveUserId, JobId, PartitionKey};

/// Permission for one concrete operation; read access never implies mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagementOperation {
    InspectHealth,
    InspectEligibility,
    CheckPartitionConsistency,
    CheckQueueConsistency,
    RepairPartitionCounters,
    RepairQueue,
    ListActiveQueues,
    InspectQueueDispatch,
    InspectJob,
    InspectJobDeliveries,
    WakeRetry,
    CancelJob,
    ExpireJob,
    SetPause,
    SetDrain,
    SetQueueHold,
    SetQueueWeight,
    SetUserDisplayAlias,
    SetProviderDisplayAlias,
    SetProviderRate,
    SetProviderConcurrency,
    SetUnstartedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagementTarget {
    pub partition: PartitionKey,
    pub effective_user: Option<EffectiveUserId>,
    pub job_id: Option<JobId>,
    pub operation: ManagementOperation,
}

/// No credentials, extractor details, or provider errors are exposed to callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationError {
    Unauthenticated,
    Forbidden,
    Unavailable,
}
impl fmt::Display for AuthorizationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::Unavailable => "authorization unavailable",
        })
    }
}
impl Error for AuthorizationError {}
pub type AuthorizationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ActorId, AuthorizationError>> + Send + 'a>>;

/// Required application boundary. Verify the opaque Bearer credential and grant
/// access to this exact operation and target; return its authenticated actor.
/// There is no built-in identity provider or permissive implementation.
pub trait ManagementAuthorizer: Send + Sync {
    fn authorize<'a>(
        &'a self,
        bearer: &'a str,
        target: &'a ManagementTarget,
    ) -> AuthorizationFuture<'a>;
}

/// Rejects absent, repeated, malformed, or non-Bearer headers before invoking
/// application policy. Credentials are borrowed and never logged or returned.
pub async fn authorize_bearer(
    authorizer: &dyn ManagementAuthorizer,
    headers: &HeaderMap,
    target: &ManagementTarget,
) -> Result<ActorId, AuthorizationError> {
    authorizer
        .authorize(bearer_credential(headers)?, target)
        .await
}

pub(crate) fn bearer_credential(headers: &HeaderMap) -> Result<&str, AuthorizationError> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let value = values.next().ok_or(AuthorizationError::Unauthenticated)?;
    if values.next().is_some() {
        return Err(AuthorizationError::Unauthenticated);
    }
    let (scheme, bearer) = value
        .to_str()
        .map_err(|_| AuthorizationError::Unauthenticated)?
        .split_once(' ')
        .ok_or(AuthorizationError::Unauthenticated)?;
    if !scheme.eq_ignore_ascii_case("bearer")
        || bearer.is_empty()
        || bearer.bytes().any(|b| b.is_ascii_whitespace())
    {
        return Err(AuthorizationError::Unauthenticated);
    }
    Ok(bearer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wdrr_scheduler_core::{NamespaceId, ProviderId, TenantId};
    struct Policy(AtomicUsize);
    impl ManagementAuthorizer for Policy {
        fn authorize<'a>(
            &'a self,
            bearer: &'a str,
            target: &'a ManagementTarget,
        ) -> AuthorizationFuture<'a> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                if bearer != "synthetic-reader" {
                    return Err(AuthorizationError::Unauthenticated);
                }
                if target.partition.provider.as_str() != "provider"
                    || target.operation != ManagementOperation::InspectHealth
                {
                    return Err(AuthorizationError::Forbidden);
                }
                Ok(ActorId::new("authenticated-reader").unwrap())
            })
        }
    }
    fn target() -> ManagementTarget {
        ManagementTarget {
            partition: PartitionKey::new(
                NamespaceId::new("sample").unwrap(),
                TenantId::new("tenant").unwrap(),
                ProviderId::new("provider").unwrap(),
            ),
            effective_user: None,
            job_id: None,
            operation: ManagementOperation::InspectHealth,
        }
    }
    #[tokio::test]
    async fn invalid_credentials_never_reach_application_policy() {
        let policy = Policy(AtomicUsize::new(0));
        let mut headers = HeaderMap::new();
        assert_eq!(
            authorize_bearer(&policy, &headers, &target()).await,
            Err(AuthorizationError::Unauthenticated)
        );
        for value in [
            "Bearer",
            "Bearer ",
            "Basic synthetic",
            "Bearer two tokens",
            "Bearer  token",
        ] {
            headers.insert(AUTHORIZATION, HeaderValue::from_str(value).unwrap());
            assert_eq!(
                authorize_bearer(&policy, &headers, &target()).await,
                Err(AuthorizationError::Unauthenticated)
            );
        }
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer synthetic-reader"),
        );
        headers.append(AUTHORIZATION, HeaderValue::from_static("Bearer another"));
        assert_eq!(
            authorize_bearer(&policy, &headers, &target()).await,
            Err(AuthorizationError::Unauthenticated)
        );
        assert_eq!(policy.0.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn policy_is_scoped_to_the_operation_and_target_and_supplies_the_actor() {
        let policy = Policy(AtomicUsize::new(0));
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_static("bEaReR synthetic-reader"),
        );
        assert_eq!(
            authorize_bearer(&policy, &headers, &target()).await,
            Ok(ActorId::new("authenticated-reader").unwrap())
        );
        let mut denied = target();
        denied.operation = ManagementOperation::SetPause;
        assert_eq!(
            authorize_bearer(&policy, &headers, &denied).await,
            Err(AuthorizationError::Forbidden)
        );
        denied = target();
        denied.partition.provider = ProviderId::new("other").unwrap();
        assert_eq!(
            authorize_bearer(&policy, &headers, &denied).await,
            Err(AuthorizationError::Forbidden)
        );
    }
}
