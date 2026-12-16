mod support {
    pub mod postgres;
    pub mod transaction_retry;
}
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::{
    postgres::PostgresFixture,
    transaction_retry::{Samples, calls, inject, policy, snapshot},
};
use wdrr_scheduler_core::{
    ActorId, EffectiveUserId, ErrorCode, NamespaceId, PartitionKey, ProviderId, TenantId,
    UserRateCommand, UserRateError, UserRateInspectionRepository, UserRateKey, UserRateLimit,
    UserRateOutcome, UserRateRepository, UserRateScope,
};
use wdrr_scheduler_postgres::{PostgresUserRateRepository, migrate_postgres};
fn command(scope: UserRateScope, seconds: u64) -> UserRateCommand {
    UserRateCommand {
        key: scope.key(
            &PartitionKey::new(
                NamespaceId::new("sample").unwrap(),
                TenantId::new("tenant").unwrap(),
                ProviderId::new("provider").unwrap(),
            ),
            &EffectiveUserId::new("user").unwrap(),
        ),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("rate-tuning").unwrap(),
        rate: UserRateLimit::new(Duration::from_secs(seconds)).unwrap(),
    }
}
async fn seed(f: &PostgresFixture) -> Result<(), sqlx::Error> {
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us, next_allowed_at, last_start_at) VALUES ('provider', 'sample', 'tenant', 'provider', 'user', 3600000000, clock_timestamp() + interval '59 minutes', clock_timestamp() - interval '1 minute'), ('tenant', 'sample', 'tenant', '', 'user', 3600000000, clock_timestamp() + interval '59 minutes', clock_timestamp() - interval '1 minute'), ('namespace', 'sample', '', '', 'user', 3600000000, clock_timestamp() + interval '59 minutes', clock_timestamp() - interval '1 minute')").execute(&f.pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exact_scopes_preserve_start_anchor_committed_slots_and_other_shared_keys()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let repo = PostgresUserRateRepository::new(f.pool.clone());
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        let original = repo.user_rate(&command(scope, 1).key).await?.unwrap();
        let before = snapshot(&f).await?;
        assert_eq!(
            repo.set_user_rate(&command(scope, 300_000_000_000)).await,
            Err(UserRateError::InvalidInterval)
        );
        assert_eq!(snapshot(&f).await?, before);
        let others: Vec<String> = sqlx::query_scalar(
            "SELECT to_jsonb(r)::text FROM scheduler_user_rates r WHERE scope <> $1 ORDER BY scope",
        )
        .bind(match scope {
            UserRateScope::ProviderOnly => "provider",
            UserRateScope::TenantGlobal => "tenant",
            UserRateScope::NamespaceGlobal => "namespace",
        })
        .fetch_all(&f.pool)
        .await?;
        for (index, (seconds, bound)) in
            [(10800, 10800), (7200, 10800), (14400, 14400), (1800, 14400)]
                .into_iter()
                .enumerate()
        {
            let cmd = command(scope, seconds);
            let UserRateOutcome::Changed(current) = repo.set_user_rate(&cmd).await? else {
                panic!("expected change");
            };
            assert_eq!(current.version, index as u64 + 2);
            assert_eq!(
                current.last_authorized_start_at,
                original.last_authorized_start_at
            );
            assert_eq!(
                current
                    .next_slot_at
                    .unwrap()
                    .duration_since(original.last_authorized_start_at.unwrap())?,
                Duration::from_secs(bound)
            );
            let before = snapshot(&f).await?;
            assert_eq!(
                repo.set_user_rate(&cmd).await?,
                UserRateOutcome::AlreadyInRequestedState(current)
            );
            assert_eq!(snapshot(&f).await?, before);
        }
        assert_eq!(sqlx::query_scalar::<_, String>("SELECT to_jsonb(r)::text FROM scheduler_user_rates r WHERE scope <> $1 ORDER BY scope").bind(match scope { UserRateScope::ProviderOnly => "provider", UserRateScope::TenantGlobal => "tenant", UserRateScope::NamespaceGlobal => "namespace" }).fetch_all(&f.pool).await?, others);
    }
    let audit: (i64, bool) = sqlx::query_as("SELECT count(*), bool_and(scope = 'user-rate' AND actor = 'operator' AND reason = 'rate-tuning' AND effective_user = 'user' AND corrected_user_rate_version = previous_user_rate_version + 1 AND corrected_user_next_slot_at >= previous_user_next_slot_at) FROM scheduler_audit").fetch_one(&f.pool).await?;
    assert_eq!(audit, (12, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn missing_never_started_bounds_and_audit_failure_leave_exact_state()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    let repo = PostgresUserRateRepository::new(f.pool.clone());
    let mut cmd = command(UserRateScope::ProviderOnly, 7200);
    let before = snapshot(&f).await?;
    cmd.key = UserRateKey::Namespace {
        namespace: NamespaceId::new("sample").unwrap(),
        user: EffectiveUserId::new("absent").unwrap(),
    };
    assert_eq!(repo.user_rate(&cmd.key).await?, None);
    assert_eq!(repo.set_user_rate(&cmd).await?, UserRateOutcome::NotFound);
    assert_eq!(snapshot(&f).await?, before);
    cmd = command(UserRateScope::NamespaceGlobal, 7200);
    sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = NULL, last_start_at = NULL WHERE scope = 'namespace'").execute(&f.pool).await?;
    let before_time: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&f.pool)
        .await?;
    let UserRateOutcome::Changed(current) = repo.set_user_rate(&cmd).await? else {
        panic!("expected change");
    };
    assert_eq!(current.last_authorized_start_at, None);
    assert!(chrono::DateTime::<chrono::Utc>::from(current.next_slot_at.unwrap()) >= before_time);
    sqlx::query("UPDATE scheduler_user_rates SET policy_version = 9223372036854775807 WHERE scope = 'namespace'").execute(&f.pool).await?;
    cmd.rate = UserRateLimit::new(Duration::from_secs(1)).unwrap();
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.set_user_rate(&cmd).await,
        Err(UserRateError::VersionExhausted)
    );
    assert_eq!(snapshot(&f).await?, before);
    cmd = command(UserRateScope::ProviderOnly, 1);
    cmd.rate = UserRateLimit::new(Duration::from_micros(i64::MAX as u64)).unwrap();
    assert_eq!(
        repo.set_user_rate(&cmd).await,
        Err(UserRateError::InvalidInterval)
    );
    assert_eq!(snapshot(&f).await?, before);
    inject(&f, "audit", "23505", 1).await?;
    cmd = command(UserRateScope::ProviderOnly, 7200);
    assert_eq!(
        repo.set_user_rate(&cmd).await,
        Err(UserRateError::Unavailable)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(calls(&f).await?, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shared_setters_serialize_and_retry_only_confirmed_aborts()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let f = PostgresFixture::start().await?;
        seed(&f).await?;
        inject(&f, "audit", state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresUserRateRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(1)),
        );
        let cmd = command(UserRateScope::TenantGlobal, 7200);
        let (first, second) = tokio::join!(repo.set_user_rate(&cmd), repo.set_user_rate(&cmd));
        let outcomes = [first?, second?];
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| matches!(o, UserRateOutcome::Changed(_)))
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| matches!(o, UserRateOutcome::AlreadyInRequestedState(_)))
                .count(),
            1
        );
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scheduler_audit")
                .fetch_one(&f.pool)
                .await?,
            1
        );
        assert_eq!(repo.user_rate(&cmd.key).await?.unwrap().version, 2);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retry_exhaustion_nonretryable_legacy_and_dropped_backoff_preserve_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, attempts, expected_calls, jitter) in
        [("40001", 2, 2, 1), ("23505", 2, 1, 0), ("40P01", 0, 1, 0)]
    {
        let f = PostgresFixture::start().await?;
        seed(&f).await?;
        inject(&f, "audit", state, 10).await?;
        let before = snapshot(&f).await?;
        let samples = Arc::new(Samples::default());
        let repo = if attempts == 0 {
            PostgresUserRateRepository::new(f.pool.clone())
        } else {
            PostgresUserRateRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), attempts, Duration::from_millis(1)),
            )
        };
        assert_eq!(
            repo.set_user_rate(&command(UserRateScope::NamespaceGlobal, 7200))
                .await,
            Err(UserRateError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), jitter);
    }
    let f = PostgresFixture::start().await?;
    seed(&f).await?;
    inject(&f, "audit", "40001", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresUserRateRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_secs(60)),
    );
    let cmd = command(UserRateScope::ProviderOnly, 7200);
    let before = snapshot(&f).await?;
    let mut attempt = repo.set_user_rate(&cmd);
    tokio::select! { result = &mut attempt => panic!("unexpected result: {result:?}"), _ = samples.sampled.notified() => {} }
    drop(attempt);
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(calls(&f).await?, 1);
    // The aborted transaction released its shared row lock before backoff.
    sqlx::query("SELECT 1 FROM scheduler_user_rates FOR UPDATE NOWAIT")
        .execute(&f.pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retry_revalidates_competing_policy_and_current_version_bounds()
-> Result<(), Box<dyn std::error::Error>> {
    for scenario in ["same", "different", "exhausted"] {
        let f = PostgresFixture::start().await?;
        seed(&f).await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repo = PostgresUserRateRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_secs(2)),
        );
        let cmd = command(UserRateScope::TenantGlobal, 7200);
        let mut attempt = repo.set_user_rate(&cmd);
        tokio::select! { result = &mut attempt => panic!("unexpected result: {result:?}"), _ = samples.sampled.notified() => {} }
        let competing = PostgresUserRateRepository::new(f.pool.clone());
        let other = command(
            UserRateScope::TenantGlobal,
            if scenario == "same" { 7200 } else { 10800 },
        );
        let UserRateOutcome::Changed(current) = competing.set_user_rate(&other).await? else {
            panic!("competing setter must change policy");
        };
        if scenario == "exhausted" {
            // Fixture-only exhaustion, not a supported direct policy mutation API.
            sqlx::query("UPDATE scheduler_user_rates SET policy_version = 9223372036854775807 WHERE scope = 'tenant'").execute(&f.pool).await?;
        }
        let retained = snapshot(&f).await?;
        let result = attempt.await;
        match scenario {
            "same" => {
                assert_eq!(result?, UserRateOutcome::AlreadyInRequestedState(current));
                assert_eq!(snapshot(&f).await?, retained);
                assert_eq!(calls(&f).await?, 2);
            }
            "different" => {
                let UserRateOutcome::Changed(updated) = result? else {
                    panic!("retry must change current policy");
                };
                assert_eq!(updated.version, 3);
                assert_eq!(
                    updated.last_authorized_start_at,
                    current.last_authorized_start_at
                );
                assert_eq!(updated.next_slot_at, current.next_slot_at);
                let actual: (i64, i64, i64, String) = sqlx::query_as("SELECT previous_user_interval_us, previous_user_rate_version, corrected_user_rate_version, actor FROM scheduler_audit ORDER BY audit_id DESC LIMIT 1").fetch_one(&f.pool).await?;
                assert_eq!(actual, (10800000000, 2, 3, "operator".into()));
                assert_eq!(calls(&f).await?, 3);
            }
            "exhausted" => {
                assert_eq!(result, Err(UserRateError::VersionExhausted));
                assert_eq!(snapshot(&f).await?, retained);
                assert_eq!(calls(&f).await?, 2);
            }
            _ => unreachable!(),
        }
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
