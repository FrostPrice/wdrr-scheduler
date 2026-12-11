use std::collections::BTreeSet;
use wdrr_scheduler_cache::{CacheCodecError, ProjectionIdentity, ProjectionKey};
use wdrr_scheduler_core::*;
fn partition(ns: &str, tenant: &str, provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new(ns).unwrap(),
        TenantId::new(tenant).unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}
fn identity(k: &ProjectionKey) -> ProjectionIdentity {
    ProjectionIdentity::new("deployment", k).unwrap()
}
#[test]
fn stable_identity_matches_independently_computed_sha256_vector() {
    let k = ProjectionKey::ProviderRate(partition("sample", "tenant", "provider"));
    assert_eq!(
        identity(&k).storage_key(),
        "wdrr-cache:v1:aee50b18a03c89e4883a5acadf5c8614dd7fd2f111c3b616e1a8d6427edc3e3f:cb531dcb4b30b4694b581a0da1484a1f4eff2a5d6f27399b356799299a1fbdfd"
    );
    assert_eq!(identity(&k), identity(&k));
    assert_ne!(
        identity(&k),
        ProjectionIdentity::new("another-deployment", &k).unwrap()
    );
}
#[test]
fn families_shared_scopes_page_cursors_and_budgets_never_alias() {
    let p = partition("sample", "tenant", "provider");
    let user = EffectiveUserId::new("user/private").unwrap();
    let mut keys = vec![
        ProjectionKey::ProviderRate(p.clone()),
        ProjectionKey::ProviderConcurrency(p.clone()),
        ProjectionKey::UnstartedCapacity(p.clone()),
        ProjectionKey::PartitionHealth(p.clone()),
    ];
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        keys.push(ProjectionKey::UserRate(scope.key(&p, &user)));
    }
    for after in [None, Some(1), Some(9007199254740993)] {
        for size in [1, 2] {
            let page = ActiveQueuePage::new(after, size).unwrap();
            keys.push(ProjectionKey::ActiveQueues {
                partition: p.clone(),
                page: page.clone(),
            });
            for alias in ["Billing", "Reports"] {
                keys.push(ProjectionKey::ActiveQueues {
                    partition: p.clone(),
                    page: page
                        .clone()
                        .with_user_match(DisplayAlias::new(alias).unwrap()),
                });
            }
        }
    }
    for size in [1, 2, 1000] {
        keys.push(ProjectionKey::Wake {
            partition: p.clone(),
            limit: EligibilityLimit::new(size).unwrap(),
        });
    }
    let values: BTreeSet<_> = keys.iter().map(identity).collect();
    assert_eq!(values.len(), keys.len());
    for value in values {
        assert!(value.storage_key().len() < 160);
        for raw in [
            "sample",
            "tenant",
            "provider",
            "user/private",
            "deployment",
            "Billing",
            "Reports",
        ] {
            assert!(!value.storage_key().contains(raw));
        }
    }
}
#[test]
fn opaque_component_boundaries_and_utf8_are_preserved() {
    let mut values = BTreeSet::new();
    for (ns, tenant, provider) in [
        ("a", "bc", "d"),
        ("ab", "c", "d"),
        ("a:b", "c", "d"),
        ("a", "b:c", "d"),
        ("a", "b", "c:d"),
        ("á", "tenant", "provider"),
        ("a\"", "tenant", "provider"),
        ("a", "tenant", "provider/other"),
    ] {
        assert!(
            values.insert(identity(&ProjectionKey::ProviderRate(partition(
                ns, tenant, provider
            ))))
        );
    }
}
#[test]
fn invalid_deployment_namespaces_are_refused_without_exposing_the_input() {
    let key = ProjectionKey::ProviderRate(partition("sample", "tenant", "provider"));
    for ns in [
        String::new(),
        "x".repeat(256),
        "é".repeat(128),
        "synthetic-private\0namespace".into(),
    ] {
        let error = ProjectionIdentity::new(&ns, &key).unwrap_err();
        assert_eq!(error, CacheCodecError::InvalidNamespace);
        assert_eq!(error.to_string(), "invalid cache deployment namespace");
    }
    assert!(ProjectionIdentity::new(&"é".repeat(127), &key).is_ok());
}
