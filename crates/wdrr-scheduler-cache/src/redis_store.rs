use crate::{CacheEntryLimit, CacheSettingsError, ProjectionIdentity};
use redis::{AsyncConnectionConfig, Client, Cmd, FromRedisValue, aio::MultiplexedConnection};
use std::{
    error::Error,
    fmt,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

// One exact key, no loops. The body cannot be returned above the supplied bound.
// Missing/nonexpiring/overlong-TTL and wrong-type entries are disposable misses.
const READ: &str = r#"
local ttl = redis.call('PTTL', KEYS[1])
if ttl <= 0 or ttl > tonumber(ARGV[2]) then return nil end
local len = redis.call('STRLEN', KEYS[1])
if len == 0 or len > tonumber(ARGV[1]) then return nil end
return {redis.call('GET', KEYS[1]), ttl}
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedisCacheSettings {
    ttl_millis: u64,
    read_timeout: Duration,
    write_timeout: Duration,
}
impl RedisCacheSettings {
    /// Redis expiry is floored to milliseconds; no positive budget is defaulted.
    pub fn new(
        ttl: Duration,
        read_timeout: Duration,
        write_timeout: Duration,
    ) -> Result<Self, CacheSettingsError> {
        let ttl_millis = ttl.as_millis();
        if ttl_millis == 0
            || ttl_millis > i64::MAX as u128
            || Instant::now().checked_add(ttl).is_none()
        {
            return Err(CacheSettingsError::InvalidTtl);
        }
        for timeout in [read_timeout, write_timeout] {
            if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
                return Err(CacheSettingsError::InvalidTimeout);
            }
        }
        Ok(Self {
            ttl_millis: ttl_millis as u64,
            read_timeout,
            write_timeout,
        })
    }
    pub fn ttl(self) -> Duration {
        Duration::from_millis(self.ttl_millis)
    }
    pub fn read_timeout(self) -> Duration {
        self.read_timeout
    }
    pub fn write_timeout(self) -> Duration {
        self.write_timeout
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisCacheError {
    Unavailable,
    Timeout,
    InvalidEntry,
}
impl fmt::Display for RedisCacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "Redis cache unavailable",
            Self::Timeout => "Redis cache operation timed out",
            Self::InvalidEntry => "invalid Redis cache entry",
        })
    }
}
impl Error for RedisCacheError {}
/// Bounded opaque envelope plus conservative remaining server residency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisProjectionEntry {
    pub bytes: Vec<u8>,
    pub remaining_ttl: Duration,
}
/// Exact-key Redis storage. Applications own endpoint, credentials, TLS and hosting.
///
/// Uses one lazy serialized connection; operation budgets include waiting for it.
/// Cancellation/errors drop the in-flight connection handle. The redis-rs driver
/// is the only internal task; this adapter starts no retry/rebuild/background loop.
/// Does not validate envelopes; composition must also use `ProjectionCodec`.
pub struct RedisProjectionStore {
    client: Client,
    settings: RedisCacheSettings,
    connection: Mutex<Option<MultiplexedConnection>>,
}
impl RedisProjectionStore {
    pub fn new(client: Client, settings: RedisCacheSettings) -> Self {
        Self {
            client,
            settings,
            connection: Mutex::new(None),
        }
    }
    pub fn settings(&self) -> RedisCacheSettings {
        self.settings
    }
    async fn execute<T: FromRedisValue>(
        &self,
        command: Cmd,
        timeout: Duration,
    ) -> Result<T, RedisCacheError> {
        crate::read::timeout(timeout, async {
            let mut slot = self.connection.lock().await;
            // Taking ownership ensures cancellation cannot retain a connection
            // with an unfinished command. Waiters have their own bounded budgets.
            let mut connection = match slot.take() {
                Some(connection) => connection,
                None => self
                    .client
                    .get_multiplexed_async_connection_with_config(
                        &AsyncConnectionConfig::new()
                            .set_connection_timeout(Some(timeout))
                            // This handle is reused across operations with
                            // different budgets. The outer timeout covers the
                            // entire command, including connection setup.
                            .set_response_timeout(None),
                    )
                    .await
                    .map_err(|_| RedisCacheError::Unavailable)?,
            };
            let result = command
                .query_async(&mut connection)
                .await
                .map_err(|_| RedisCacheError::Unavailable);
            if result.is_ok() {
                *slot = Some(connection);
            }
            result
        })
        .await
        .map_err(|_| RedisCacheError::Timeout)?
    }
    pub async fn read(
        &self,
        identity: &ProjectionIdentity,
        limit: CacheEntryLimit,
    ) -> Result<Option<RedisProjectionEntry>, RedisCacheError> {
        Ok(self
            .read_with_deadline(identity, limit)
            .await?
            .and_then(|(bytes, deadline)| {
                let remaining_ttl = deadline.saturating_duration_since(Instant::now());
                (!remaining_ttl.is_zero()).then_some(RedisProjectionEntry {
                    bytes,
                    remaining_ttl,
                })
            }))
    }
    /// Keep one absolute deadline from before the command through L1
    /// promotion. Re-anchoring a duration after an await could extend expiry.
    pub(crate) async fn read_with_deadline(
        &self,
        identity: &ProjectionIdentity,
        limit: CacheEntryLimit,
    ) -> Result<Option<(Vec<u8>, Instant)>, RedisCacheError> {
        let started = Instant::now();
        let mut command = redis::cmd("EVAL");
        command
            .arg(READ)
            .arg(1)
            .arg(identity.storage_key())
            .arg(limit.get())
            .arg(self.settings.ttl_millis);
        let value: Option<(Vec<u8>, i64)> =
            self.execute(command, self.settings.read_timeout).await?;
        let Some((bytes, millis)) = value else {
            return Ok(None);
        };
        if bytes.is_empty()
            || bytes.len() > limit.get()
            || millis <= 0
            || millis as u64 > self.settings.ttl_millis
        {
            return Err(RedisCacheError::InvalidEntry);
        }
        // Subtract a millisecond for Redis timestamp precision.
        Ok(started
            .checked_add(Duration::from_millis(millis as u64 - 1))
            .filter(|deadline| *deadline > Instant::now())
            .map(|deadline| (bytes, deadline)))
    }
    pub async fn write(
        &self,
        identity: &ProjectionIdentity,
        bytes: &[u8],
        limit: CacheEntryLimit,
    ) -> Result<(), RedisCacheError> {
        if bytes.is_empty() || bytes.len() > limit.get() {
            return Err(RedisCacheError::InvalidEntry);
        }
        let mut command = redis::cmd("SET");
        command
            .arg(identity.storage_key())
            .arg(bytes)
            .arg("PX")
            .arg(self.settings.ttl_millis);
        self.execute::<()>(command, self.settings.write_timeout)
            .await
    }
    /// Deletes only the supplied adapter identity, never an enumeration/database.
    pub async fn remove(&self, identity: &ProjectionIdentity) -> Result<(), RedisCacheError> {
        let mut command = redis::cmd("DEL");
        command.arg(identity.storage_key());
        self.execute::<u64>(command, self.settings.write_timeout)
            .await
            .map(|_| ())
    }
}
