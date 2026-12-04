//! Test-only observations: actual SQLx acquisition events and sampled DB waits.
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
    span::{Attributes, Id, Record},
};

type Error = Box<dyn std::error::Error + Send + Sync>;
const ACQUIRE_TARGET: &str = "sqlx::pool::acquire";
const MAX_EPISODES: usize = 100_000;
const MAX_SAMPLES: usize = 100_000;

#[derive(Clone, Default)]
pub struct Acquisitions(Arc<Mutex<BTreeMap<&'static str, Vec<u128>>>>);
impl Acquisitions {
    pub async fn measure<F: Future>(&self, operation: &'static str, future: F) -> F::Output {
        future
            .with_subscriber(Capture {
                samples: self.clone(),
                operation,
            })
            .await
    }
    pub fn append(&self, name: &'static str, values: &mut Vec<u128>) {
        self.0
            .lock()
            .unwrap()
            .entry(name)
            .or_default()
            .append(values);
    }
    pub fn take(&self) -> BTreeMap<&'static str, Vec<u128>> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}
struct Capture {
    samples: Acquisitions,
    operation: &'static str,
}
struct Seconds(Option<f64>);
impl Visit for Seconds {
    fn record_f64(&mut self, field: &Field, value: f64) {
        // SQLx 0.8.6 spells this field "aquired". Accept the corrected name too;
        // calibration checks fail if an upgrade stops emitting numeric samples.
        if matches!(field.name(), "aquired_after_secs" | "acquired_after_secs") {
            self.0 = Some(value);
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}
impl Subscriber for Capture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == ACQUIRE_TARGET
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() != ACQUIRE_TARGET {
            return;
        }
        let mut seconds = Seconds(None);
        event.record(&mut seconds);
        if let Some(value) = seconds.0.filter(|v| v.is_finite() && *v >= 0.0) {
            self.samples
                .0
                .lock()
                .unwrap()
                .entry(self.operation)
                .or_default()
                .push((value * 1_000_000.0) as u128);
        }
    }
}

pub async fn pool(source: &PgPool, maximum: u32, role: &str) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(maximum)
        .acquire_time_level(log::LevelFilter::Info)
        .acquire_slow_level(log::LevelFilter::Off)
        .connect_with((*source.connect_options()).clone().application_name(role))
        .await
}

pub fn distribution(prefix: &str, values: &mut [u128]) {
    if values.is_empty() {
        return;
    }
    values.sort_unstable();
    let percentile = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    println!(
        "{prefix} samples={} p50_us={} p95_us={} p99_us={} max_us={}",
        values.len(),
        percentile(50),
        percentile(95),
        percentile(99),
        values.last().unwrap()
    );
}

#[derive(Default)]
pub struct LockSamples {
    pub samples: usize,
    pub observed_wait_rows: u64,
    pub max_waiters: usize,
    pub truncated: bool,
    episodes: BTreeMap<(String, i32, i64), u64>,
    pub query_us: Vec<u128>,
}
impl LockSamples {
    pub async fn sample(&mut self, pool: &PgPool) -> Result<(), sqlx::Error> {
        if self.samples >= MAX_SAMPLES {
            self.truncated = true;
            return Ok(());
        }
        let started = Instant::now();
        // Statement time precedes the lock snapshot: do not count query time
        // after a sampled waiter may already have been released.
        let rows=sqlx::query("SELECT a.application_name,l.pid,(extract(epoch FROM l.waitstart)*1000000)::bigint AS since_us,GREATEST(0,extract(epoch FROM statement_timestamp()-l.waitstart)*1000000)::bigint AS age_us FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE NOT l.granted AND l.waitstart IS NOT NULL AND a.datid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND a.application_name IN ('retention_load_writer','retention_load_maintenance')")
            .fetch_all(pool).await?;
        self.query_us.push(started.elapsed().as_micros());
        self.samples += 1;
        self.observed_wait_rows += rows.len() as u64;
        self.max_waiters = self.max_waiters.max(rows.len());
        for row in rows {
            let key = (
                row.get::<String, _>("application_name"),
                row.get::<i32, _>("pid"),
                row.get::<i64, _>("since_us"),
            );
            if self.episodes.len() >= MAX_EPISODES && !self.episodes.contains_key(&key) {
                self.truncated = true;
                continue;
            }
            let age = row.get::<i64, _>("age_us") as u64;
            let observed = self.episodes.entry(key).or_default();
            *observed = (*observed).max(age);
        }
        Ok(())
    }
    pub fn report(&mut self, enabled: bool, trial: usize) {
        for role in ["retention_load_writer", "retention_load_maintenance"] {
            let ages: Vec<_> = self
                .episodes
                .iter()
                .filter(|((name, _, _), _)| name == role)
                .map(|(_, age)| *age)
                .collect();
            println!(
                "retention_load trial={trial} enabled={enabled} observation=db_lock role={role} samples={} episodes={} sampled_wait_lower_bound_us={} max_observed_age_us={} max_waiters_all_roles={} truncated={}",
                self.samples,
                ages.len(),
                ages.iter().sum::<u64>(),
                ages.iter().max().copied().unwrap_or(0),
                self.max_waiters,
                self.truncated
            );
        }
        distribution(
            &format!(
                "retention_load trial={trial} enabled={enabled} operation=lock_observer_query"
            ),
            &mut self.query_us,
        );
    }
}
pub async fn monitor(
    pool: PgPool,
    mut stop: watch::Receiver<bool>,
) -> Result<LockSamples, sqlx::Error> {
    let mut observations = LockSamples::default();
    loop {
        observations.sample(&pool).await?;
        if *stop.borrow() || stop.has_changed().is_err() {
            return Ok(observations);
        }
        tokio::select! {_ = tokio::time::sleep(Duration::from_millis(5))=>{},_ = stop.changed()=>{}}
    }
}

pub async fn table_stats(
    pool: &PgPool,
    label: &str,
    enabled: bool,
    trial: usize,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(pool)
        .await?;
    let row=sqlx::query("SELECT COALESCE(sum(n_live_tup),0)::bigint AS live,COALESCE(sum(n_dead_tup),0)::bigint AS dead,COALESCE(sum(vacuum_count),0)::bigint AS manual,COALESCE(sum(autovacuum_count),0)::bigint AS automatic FROM pg_stat_user_tables WHERE relname LIKE 'scheduler_%'").fetch_one(pool).await?;
    println!(
        "retention_load trial={trial} enabled={enabled} observation=table_stats phase={label} estimated_live={} estimated_dead={} vacuum_count={} autovacuum_count={}",
        row.get::<i64, _>("live"),
        row.get::<i64, _>("dead"),
        row.get::<i64, _>("manual"),
        row.get::<i64, _>("automatic")
    );
    Ok(())
}
pub async fn observe_tables(
    pool: &PgPool,
    seconds: u64,
    enabled: bool,
    trial: usize,
) -> Result<(), Error> {
    table_stats(pool, "after_cleanup", enabled, trial).await?;
    let end = tokio::time::Instant::now() + Duration::from_secs(seconds);
    while tokio::time::Instant::now() < end {
        tokio::time::sleep_until(end.min(tokio::time::Instant::now() + Duration::from_secs(5)))
            .await;
        table_stats(pool, "settling", enabled, trial).await?;
    }
    Ok(())
}
