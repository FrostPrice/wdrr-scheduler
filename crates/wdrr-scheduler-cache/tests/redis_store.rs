#![cfg(feature = "redis")]
use std::time::Duration;
use testcontainers_modules::{
    redis::Redis,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
fn id(provider: &str) -> ProjectionIdentity {
    ProjectionIdentity::new(
        "deployment",
        &ProjectionKey::ProviderRate(PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new(provider).unwrap(),
        )),
    )
    .unwrap()
}
fn settings(ttl: Duration) -> RedisCacheSettings {
    RedisCacheSettings::new(ttl, Duration::from_secs(1), Duration::from_secs(1)).unwrap()
}
async fn fixture() -> (ContainerAsync<Redis>, redis::Client) {
    let container = Redis::default()
        .with_tag("7.4-alpine")
        .start()
        .await
        .expect("start disposable Redis fixture");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let client = redis::Client::open(format!("redis://{host}:{port}/")).unwrap();
    (container, client)
}
#[test]
fn redis_settings_floor_without_extending_ttl_and_errors_are_sanitized() {
    for ttl in [Duration::ZERO, Duration::from_nanos(999_999), Duration::MAX] {
        assert_eq!(
            RedisCacheSettings::new(ttl, Duration::from_secs(1), Duration::from_secs(1)),
            Err(CacheSettingsError::InvalidTtl)
        );
    }
    for timeout in [Duration::ZERO, Duration::MAX] {
        assert!(
            RedisCacheSettings::new(Duration::from_secs(1), timeout, Duration::from_secs(1))
                .is_err()
        );
        assert!(
            RedisCacheSettings::new(Duration::from_secs(1), Duration::from_secs(1), timeout)
                .is_err()
        );
    }
    let s = settings(Duration::from_nanos(1_999_999));
    assert_eq!(s.ttl(), Duration::from_millis(1));
    assert_eq!(s.read_timeout(), Duration::from_secs(1));
    assert_eq!(s.write_timeout(), Duration::from_secs(1));
    assert_eq!(
        RedisCacheError::Unavailable.to_string(),
        "Redis cache unavailable"
    );
    assert_eq!(
        RedisCacheError::Timeout.to_string(),
        "Redis cache operation timed out"
    );
    assert_eq!(
        RedisCacheError::InvalidEntry.to_string(),
        "invalid Redis cache entry"
    );
}
#[tokio::test]
async fn unresponsive_endpoint_times_out_connection_creation_without_background_retry() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = redis::Client::open(format!("redis://{address}/")).unwrap();
    let store = RedisProjectionStore::new(
        client,
        RedisCacheSettings::new(
            Duration::from_secs(1),
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .unwrap(),
    );
    // Accept one connection without speaking RESP. Timeout includes handshake.
    let identity = id("a");
    let (result, socket) = tokio::join!(
        store.read(&identity, CacheEntryLimit::new(32).unwrap()),
        listener.accept()
    );
    let _socket = socket.unwrap();
    assert!(matches!(
        result,
        Err(RedisCacheError::Timeout | RedisCacheError::Unavailable)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(150), listener.accept())
            .await
            .is_err()
    );
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn exact_reads_writes_byte_bounds_and_deletes_preserve_unrelated_keys() {
    let (_container, client) = fixture().await;
    let store = RedisProjectionStore::new(client.clone(), settings(Duration::from_secs(3)));
    let limit = CacheEntryLimit::new(4).unwrap();
    let a = id("a");
    let b = id("b");
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    assert_eq!(
        store.write(&a, &[], limit).await,
        Err(RedisCacheError::InvalidEntry)
    );
    assert_eq!(
        store.write(&a, &[1; 5], limit).await,
        Err(RedisCacheError::InvalidEntry)
    );
    store.write(&a, &[1; 4], limit).await.unwrap();
    store.write(&b, &[2; 4], limit).await.unwrap();
    let entry = store.read(&a, limit).await.unwrap().unwrap();
    assert_eq!(entry.bytes, [1; 4]);
    assert!(entry.remaining_ttl > Duration::ZERO && entry.remaining_ttl < Duration::from_secs(3));
    assert_eq!(
        store
            .read(&a, CacheEntryLimit::new(3).unwrap())
            .await
            .unwrap(),
        None
    );
    let mut raw = client.get_multiplexed_async_connection().await.unwrap();
    let ttl: i64 = redis::cmd("PTTL")
        .arg(a.storage_key())
        .query_async(&mut raw)
        .await
        .unwrap();
    assert!(ttl > 0 && ttl <= 3000);
    store.remove(&a).await.unwrap();
    store.remove(&a).await.unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    assert_eq!(store.read(&b, limit).await.unwrap().unwrap().bytes, [2; 4]);
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn expiry_and_nonexpiring_oversized_wrong_type_or_overlong_entries_are_refused() {
    let (_container, client) = fixture().await;
    let store = RedisProjectionStore::new(client.clone(), settings(Duration::from_secs(2)));
    let mut raw = client.get_multiplexed_async_connection().await.unwrap();
    let a = id("a");
    let limit = CacheEntryLimit::new(4).unwrap();
    // The read script rejects persistent and overlong-TTL strings before GET.
    redis::cmd("SET")
        .arg(a.storage_key())
        .arg("body")
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    redis::cmd("SET")
        .arg(a.storage_key())
        .arg("body")
        .arg("PX")
        .arg(60_000)
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    redis::cmd("SET")
        .arg(a.storage_key())
        .arg(vec![b'x'; 100_000])
        .arg("PX")
        .arg(2000)
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    redis::cmd("DEL")
        .arg(a.storage_key())
        .query_async::<u64>(&mut raw)
        .await
        .unwrap();
    redis::cmd("LPUSH")
        .arg(a.storage_key())
        .arg("body")
        .query_async::<u64>(&mut raw)
        .await
        .unwrap();
    redis::cmd("PEXPIRE")
        .arg(a.storage_key())
        .arg(2000)
        .query_async::<u64>(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        store.read(&a, limit).await,
        Err(RedisCacheError::Unavailable)
    );
    let short = RedisProjectionStore::new(client, settings(Duration::from_millis(40)));
    short.write(&a, b"body", limit).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(short.read(&a, limit).await.unwrap(), None);
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn outage_discards_connection_and_later_operation_reconnects() {
    let (_container, client) = fixture().await;
    let store = RedisProjectionStore::new(
        client.clone(),
        RedisCacheSettings::new(
            Duration::from_secs(3),
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .unwrap(),
    );
    let a = id("a");
    let limit = CacheEntryLimit::new(4).unwrap();
    store.write(&a, b"body", limit).await.unwrap();
    let mut raw = client.get_multiplexed_async_connection().await.unwrap();
    // A bounded server-side outage preserves the endpoint while blocking all
    // commands. Unlike Docker restart, its dynamically mapped port cannot move.
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(500)
        .arg("ALL")
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    assert!(store.read(&a, limit).await.is_err());
    assert!(store.write(&a, b"body", limit).await.is_err());
    tokio::time::sleep(Duration::from_millis(600)).await;
    store.write(&a, b"next", limit).await.unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap().unwrap().bytes, b"next");
}

#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn reused_read_connection_allows_the_full_write_budget() {
    let (_container, client) = fixture().await;
    let store = RedisProjectionStore::new(
        client.clone(),
        RedisCacheSettings::new(
            Duration::from_secs(5),
            Duration::from_millis(150),
            Duration::from_secs(2),
        )
        .unwrap(),
    );
    let a = id("a");
    let limit = CacheEntryLimit::new(4).unwrap();
    let mut raw = client.get_multiplexed_async_connection().await.unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap(), None);
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(450)
        .arg("WRITE")
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    store.write(&a, b"body", limit).await.unwrap();
    assert_eq!(store.read(&a, limit).await.unwrap().unwrap().bytes, b"body");
}
