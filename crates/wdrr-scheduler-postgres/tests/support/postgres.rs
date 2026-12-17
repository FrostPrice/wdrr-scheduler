//! PostgreSQL connection fixture for integration tests.
//!
//! Set `WDRR_TEST_DISPOSABLE_CLUSTER_URL` for a new database per fixture on a
//! temporary cluster. The caller discards the entire cluster after the run.
//! Set `WDRR_TEST_DATABASE_URL` to use an existing test database. Otherwise
//! each fixture starts an isolated PostgreSQL container and owns it until drop.

use sqlx::{PgPool, postgres::PgPoolOptions};
use std::io;
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};

pub struct PostgresFixture {
    pub pool: PgPool,
    _container: Option<ContainerAsync<Postgres>>,
}

/// Load comparisons measure server setup and require a new instance per profile.
#[allow(dead_code)] // Only the load binaries enforce container-only fixtures.
pub fn require_fresh_container() -> io::Result<()> {
    for name in ["WDRR_TEST_DATABASE_URL", "WDRR_TEST_DISPOSABLE_CLUSTER_URL"] {
        if std::env::var_os(name).is_some() {
            return Err(io::Error::other(format!(
                "load tests require fresh containers, unset {name}"
            )));
        }
    }
    Ok(())
}

impl PostgresFixture {
    /// Fail audit writes without removing schema dependencies or reporting
    /// capture. Each caller owns a disposable fixture and verifies rollback.
    #[allow(dead_code)] // This support module is also included by unrelated tests.
    pub async fn reject_audit_inserts(&self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(
            "CREATE FUNCTION fixture_reject_audit_insert() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'synthetic audit insert failure' USING ERRCODE = 'P0001'; \
             END $$; \
             CREATE TRIGGER fixture_reject_audit_insert BEFORE INSERT ON scheduler_audit \
             FOR EACH ROW EXECUTE FUNCTION fixture_reject_audit_insert();",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        if let Some(url) = std::env::var_os("WDRR_TEST_DISPOSABLE_CLUSTER_URL") {
            // A single test can start several fixtures. Never reuse a database
            // across them, even when running one nextest case per process.
            use std::sync::atomic::{AtomicU64, Ordering};
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let name = format!(
                "wdrr_{}_{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(
                    url.to_str()
                        .ok_or_else(|| io::Error::other("invalid test cluster URL"))?,
                )
                .await?;
            sqlx::query(&format!("CREATE DATABASE {name}"))
                .execute(&admin)
                .await?;
            let options = (*admin.connect_options()).clone().database(&name);
            admin.close().await;
            let pool = PgPoolOptions::new()
                .max_connections(4)
                .connect_with(options)
                .await?;
            return Ok(Self {
                pool,
                _container: None,
            });
        }
        let (url, container) = match std::env::var("WDRR_TEST_DATABASE_URL") {
            Ok(url) => (url, None),
            Err(std::env::VarError::NotPresent) => {
                let container = Postgres::default()
                    .with_tag("17-alpine")
                    .start()
                    .await
                    .map_err(|error| {
                        io::Error::other(format!(
                            "cannot start PostgreSQL test container; start Docker or set \
                             WDRR_TEST_DATABASE_URL to a running test database: {error}"
                        ))
                    })?;
                let host = container.get_host().await?;
                let port = container.get_host_port_ipv4(5432).await?;
                (
                    format!("postgres://postgres:postgres@{host}:{port}/postgres"),
                    Some(container),
                )
            }
            Err(error) => return Err(error.into()),
        };

        let connection_target = if container.is_some() {
            "PostgreSQL test container"
        } else {
            "WDRR_TEST_DATABASE_URL"
        };
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .map_err(|error| {
                io::Error::other(format!(
                    "cannot connect to {connection_target}; check that the database is running: {error}"
                ))
            })?;
        Ok(Self {
            pool,
            _container: container,
        })
    }
}

/// Wait until another backend is blocked on a lock held by this connection.
#[allow(dead_code)] // Only lock-order tests need this synchronization point.
pub async fn wait_for_lock_waiter(
    blocker: &mut sqlx::PgConnection,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted \
             AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *blocker)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    Ok(())
}

#[allow(dead_code)]
pub fn dispatch_limits() -> wdrr_scheduler_core::ClaimTiming {
    use std::time::Duration;
    use wdrr_scheduler_core::{ExecutionTiming, HandoffLimits, ProviderLimits};
    let timing = ExecutionTiming::new(
        Duration::from_secs(1),
        Duration::from_secs(5),
        Duration::from_secs(10),
    )
    .unwrap();
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(1),
        Duration::from_secs(1),
        ProviderLimits::new(Duration::from_secs(1), 1).unwrap(),
        timing,
    )
    .unwrap();
    wdrr_scheduler_core::ClaimTiming::new(timing, handoff).unwrap()
}
