use std::sync::Arc;

use sqlx::PgPool;
use tokio::sync::Semaphore;

use super::postgres::PostgresFixture;

/// Hold SQLx pool cleanup open until the caller has probed the database locks.
pub async fn gated_pool(
    fixture: &PostgresFixture,
) -> Result<(PgPool, Arc<Semaphore>), sqlx::Error> {
    // SQLx runs after_release before flushing rollback queued by Drop.
    // Hold that cleanup task so a queued rollback cannot race this probe.
    let cleanup = Arc::new(Semaphore::new(0));
    let gate = cleanup.clone();
    let pool = sqlx::postgres::PgPoolOptions::new()
        // A retry can acquire a second connection while the first is gated.
        .max_connections(2)
        .after_release(move |_, _| {
            let gate = gate.clone();
            Box::pin(async move {
                gate.acquire().await.expect("test gate stays open").forget();
                Ok(true)
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    Ok((pool, cleanup))
}
