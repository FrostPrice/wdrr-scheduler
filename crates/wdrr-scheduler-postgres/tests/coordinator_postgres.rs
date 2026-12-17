mod support {
    pub mod dispatch_deadline;
    pub mod postgres;
    pub mod release;
}

use std::time::Duration;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    CoordinatorError, CoordinatorId, CoordinatorRepository, NamespaceId, PartitionKey, ProviderId,
    SchedulerFence, TenantId,
};
use wdrr_scheduler_postgres::{PostgresCoordinatorRepository, migrate_postgres};

fn partition(provider: &str) -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant-1").unwrap(),
        ProviderId::new(provider).unwrap(),
    )
}

async fn insert_partition(pool: &sqlx::PgPool, provider: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted) \
         VALUES ('sample', 'tenant-1', $1, 1, 'provider', 1000, 1, 1, 1, 1, 16, 10, 10, 1000, 1, 1)",
    )
    .bind(provider)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn coordinator_takeover_fences_stale_owner() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    insert_partition(&fixture.pool, "provider-1").await?;
    let repository = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let key = partition("provider-1");
    let a = CoordinatorId::new("instance-a")?;
    let b = CoordinatorId::new("instance-b")?;
    let ttl = Duration::from_secs(30);

    assert_eq!(
        repository.acquire(&partition("missing"), &a, ttl).await?,
        None
    );
    assert_eq!(
        repository.acquire(&key, &a, Duration::ZERO).await,
        Err(CoordinatorError::InvalidDuration)
    );
    assert_eq!(
        repository.acquire(&key, &a, Duration::from_nanos(1)).await,
        Err(CoordinatorError::InvalidDuration)
    );

    for seconds in [253_402_300_800, 8_500_000_000_000] {
        assert_eq!(
            repository
                .acquire(&key, &a, Duration::from_secs(seconds))
                .await,
            Err(CoordinatorError::InvalidDuration)
        );
    }

    let (left, right) = tokio::join!(
        repository.acquire(&key, &a, ttl),
        repository.acquire(&key, &b, ttl)
    );
    let (winner, loser, first) = match (left?, right?) {
        (Some(lease), None) => (&a, &b, lease),
        (None, Some(lease)) => (&b, &a, lease),
        other => panic!("expected one live coordinator, got {other:?}"),
    };
    assert_eq!(first.fence, SchedulerFence::new(1)?);
    assert_eq!(
        repository
            .renew(
                &key,
                winner,
                first.fence,
                Duration::from_secs(8_500_000_000_000)
            )
            .await,
        Err(CoordinatorError::InvalidDuration)
    );
    // A shorter request may elapse in transit. Same-owner transitions
    // preserve the longer live lease and its fence.
    let short = Duration::from_micros(1);
    assert_eq!(
        repository.renew(&key, winner, first.fence, short).await?,
        Some(first)
    );
    assert_eq!(repository.acquire(&key, winner, short).await?, Some(first));
    let renewed = repository
        .renew(&key, winner, first.fence, ttl)
        .await?
        .unwrap();
    assert_eq!(renewed.fence, first.fence);
    assert!(renewed.expires_at >= first.expires_at);
    assert_eq!(repository.renew(&key, loser, first.fence, ttl).await?, None);
    assert_eq!(repository.acquire(&key, loser, ttl).await?, None);
    let reacquired = repository.acquire(&key, winner, ttl).await?.unwrap();
    assert_eq!(reacquired.fence, first.fence);

    // Simulate the database deadline passing without a wall-clock sleep.
    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_expires_at = \
         clock_timestamp() - interval '1 second' WHERE provider = 'provider-1'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository.renew(&key, winner, first.fence, ttl).await?,
        None
    );
    let second = repository.acquire(&key, loser, ttl).await?.unwrap();
    assert_eq!(second.fence, SchedulerFence::new(2)?);
    assert_eq!(
        repository.renew(&key, winner, first.fence, ttl).await?,
        None
    );
    assert_eq!(repository.renew(&key, loser, first.fence, ttl).await?, None);
    assert_eq!(repository.acquire(&key, winner, ttl).await?, None);

    let stored: (String, i64) = sqlx::query_as(
        "SELECT coordinator_owner, coordinator_fence FROM scheduler_partitions \
         WHERE provider = 'provider-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, (loser.as_str().to_owned(), 2));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn expired_same_owner_gets_new_fence_and_exhaustion_is_rejected()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    insert_partition(&fixture.pool, "provider-2").await?;
    let repository = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let key = partition("provider-2");
    let owner = CoordinatorId::new("instance-a")?;
    let ttl = Duration::from_secs(30);
    let first = repository.acquire(&key, &owner, ttl).await?.unwrap();
    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_expires_at = \
         clock_timestamp() - interval '1 second' WHERE provider = 'provider-2'",
    )
    .execute(&fixture.pool)
    .await?;
    let second = repository.acquire(&key, &owner, ttl).await?.unwrap();
    assert_eq!(second.fence, SchedulerFence::new(first.fence.get() + 1)?);
    sqlx::query(
        "UPDATE scheduler_partitions SET coordinator_fence = $1, \
         coordinator_expires_at = clock_timestamp() - interval '1 second' \
         WHERE provider = 'provider-2'",
    )
    .bind(i64::MAX)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository.acquire(&key, &owner, ttl).await,
        Err(CoordinatorError::FenceExhausted)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn refused_coordinator_transitions_release_the_partition_before_returning()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    insert_partition(&f.pool, "provider-1").await?;
    let key = partition("provider-1");
    let owner = CoordinatorId::new("owner")?;
    let peer = CoordinatorId::new("peer")?;
    let ttl = Duration::from_secs(60);
    let lease = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key, &owner, ttl)
        .await?
        .unwrap();
    // This fits the duration type but adding it to today's clock exceeds year 9999.
    let overflow = Duration::from_secs(253_402_300_800);
    for (who, fence, duration, expected) in [
        (
            &owner,
            None,
            overflow,
            Err(CoordinatorError::InvalidDuration),
        ),
        (
            &owner,
            Some(lease.fence),
            overflow,
            Err(CoordinatorError::InvalidDuration),
        ),
        (&peer, None, ttl, Ok(None)),
        (&owner, Some(SchedulerFence::new(2)?), ttl, Ok(None)),
    ] {
        let (pool, cleanup) = support::release::gated_pool(&f).await?;
        let repo = PostgresCoordinatorRepository::new(pool.clone());
        let result = match fence {
            Some(fence) => repo.renew(&key, who, fence, duration).await,
            None => repo.acquire(&key, who, duration).await,
        };
        let stored = sqlx::query_as::<_, (String, i64, chrono::DateTime<chrono::Utc>)>(
            "SELECT coordinator_owner, coordinator_fence, coordinator_expires_at
             FROM scheduler_partitions FOR UPDATE NOWAIT",
        )
        .fetch_one(&f.pool)
        .await;
        cleanup.add_permits(1);
        pool.close().await;
        assert_eq!(result, expected);
        assert_eq!(
            stored?,
            (owner.as_str().to_owned(), 1, lease.expires_at.into())
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn expiry_during_row_write_cannot_revive_a_coordinator_fence()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    insert_partition(&f.pool, "provider-1").await?;
    let repo = PostgresCoordinatorRepository::new(f.pool.clone());
    let key = partition("provider-1");
    let owner = CoordinatorId::new("owner")?;
    let ttl = Duration::from_secs(30);
    let lease = repo.acquire(&key, &owner, ttl).await?.unwrap();
    support::dispatch_deadline::delay_write(
        &f,
        "coordinator_owner ON scheduler_partitions",
        "OLD.coordinator_expires_at",
    )
    .await?;
    for renew in [true, false] {
        sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() + interval '500 milliseconds'")
            .execute(&f.pool).await?;
        if renew {
            assert_eq!(repo.renew(&key, &owner, lease.fence, ttl).await?, None);
            let expired: bool = sqlx::query_scalar(
                "SELECT coordinator_expires_at <= clock_timestamp() FROM scheduler_partitions",
            )
            .fetch_one(&f.pool)
            .await?;
            assert!(expired);
        } else {
            let next = repo.acquire(&key, &owner, ttl).await?.unwrap();
            assert_eq!(next.fence, SchedulerFence::new(2)?);
        }
    }
    assert_eq!(support::dispatch_deadline::waits(&f).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn expiry_during_update_allows_acquisition_only_with_a_new_fence()
-> Result<(), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    insert_partition(&f.pool, "provider-1").await?;
    let repo = PostgresCoordinatorRepository::new(f.pool.clone());
    let key = partition("provider-1");
    let owner = CoordinatorId::new("owner")?;
    let ttl = Duration::from_secs(30);
    let lease = repo.acquire(&key, &owner, ttl).await?.unwrap();

    // Pause between the server time read and the UPDATE's live-fence check.
    // The sequence proves the lease was still live when each write began,
    // including writes that roll back.
    sqlx::raw_sql(
        "CREATE SEQUENCE expiry_waits;
         CREATE FUNCTION wait_for_coordinator_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE deadline timestamptz;
         BEGIN
           SELECT coordinator_expires_at INTO STRICT deadline FROM scheduler_partitions;
           IF deadline > clock_timestamp() THEN
             PERFORM nextval('expiry_waits');
             PERFORM pg_sleep_until(deadline);
           END IF;
           RETURN NULL;
         END $$;
         CREATE TRIGGER wait_for_expiry BEFORE UPDATE OF coordinator_owner
           ON scheduler_partitions FOR EACH STATEMENT
           EXECUTE FUNCTION wait_for_coordinator_expiry();",
    )
    .execute(&f.pool)
    .await?;
    let arm = async |fence: i64| {
        sqlx::query(
            "UPDATE scheduler_partitions SET coordinator_fence = $1,
                    coordinator_expires_at = clock_timestamp() + interval '500 milliseconds'",
        )
        .bind(fence)
        .execute(&f.pool)
        .await
    };
    let stored = async || {
        sqlx::query_as::<_, (i64, bool, i64)>(
            "SELECT coordinator_fence, coordinator_expires_at > clock_timestamp(),
                    (SELECT last_value FROM expiry_waits WHERE is_called)
             FROM scheduler_partitions FOR UPDATE NOWAIT",
        )
        .fetch_one(&f.pool)
        .await
    };

    arm(1).await?;
    assert_eq!(repo.renew(&key, &owner, lease.fence, ttl).await?, None);
    assert_eq!(stored().await?, (1, false, 1));

    arm(1).await?;
    let acquired = repo
        .acquire(&key, &owner, ttl)
        .await?
        .expect("new generation");
    assert_eq!(acquired.fence, SchedulerFence::new(2)?);
    assert_eq!(stored().await?, (2, true, 2));

    arm(i64::MAX).await?;
    assert_eq!(
        repo.acquire(&key, &owner, ttl).await,
        Err(CoordinatorError::FenceExhausted)
    );
    assert_eq!(stored().await?, (i64::MAX, false, 3));
    Ok(())
}
