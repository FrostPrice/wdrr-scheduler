//! Finite synthetic demand, not a production throughput or fairness acceptance test.
#[path = "support/dispatch_load.rs"]
mod load;
#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
#[allow(dead_code)]
#[path = "support/dispatch_validation.rs"]
mod validation;

#[test]
fn load_profile_bounds_and_fifo_inputs_are_deterministic() {
    load::validate_inputs();
}

#[test]
fn repeated_trial_bounds_and_order_are_deterministic() {
    load::validate_trial_schedule();
}

#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL containers"]
async fn bounded_producers_and_workers_preserve_durable_invariants() -> validation::Result<()> {
    if std::env::var_os("WDRR_TEST_DATABASE_URL").is_some() {
        return Err(std::io::Error::other("load validation refuses existing databases").into());
    }
    let profile = load::Profile::from_env().map_err(load::erase_error)?;
    for trial in 0..profile.trials {
        for (position, dense) in load::trial_order(trial).into_iter().enumerate() {
            tokio::time::timeout(profile.timeout, load::run(profile, dense, trial, position))
                .await??;
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable Docker PostgreSQL containers"]
async fn sampled_lock_waits_and_pool_occupancy_detect_a_blocked_writer() -> validation::Result<()> {
    if std::env::var_os("WDRR_TEST_DATABASE_URL").is_some() {
        return Err(std::io::Error::other("load calibration refuses existing databases").into());
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), load::calibrate()).await??;
    Ok(())
}
