//! Disposable, bounded faults under concurrent admission and worker execution.
#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
#[path = "support/resilience.rs"]
mod resilience;
#[allow(dead_code)]
#[path = "support/dispatch_validation.rs"]
mod validation;

use std::time::Duration;
use validation::Result;

#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL"]
async fn started_worker_loss_recovers_once_while_other_users_progress() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), resilience::run("worker-loss")).await??;
    Ok(())
}
#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL"]
async fn coordinator_takeover_fences_old_authority_during_concurrent_work() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), resilience::run("takeover")).await??;
    Ok(())
}
#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL"]
async fn interrupted_admission_reconnects_without_duplicate_accounting() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), resilience::run("connection-loss")).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL"]
async fn interrupted_success_completion_reconnects_and_replays_once() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), resilience::run("completion-loss")).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL"]
async fn committed_completion_with_suppressed_response_replays_without_handler() -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(60),
        resilience::run("completion-ack-loss"),
    )
    .await??;
    Ok(())
}
