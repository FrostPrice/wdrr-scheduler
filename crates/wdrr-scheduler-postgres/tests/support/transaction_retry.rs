//! Fixture-only conflict injection and complete durable snapshots.
use super::postgres::PostgresFixture;
use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use wdrr_scheduler_core::RetryBackoff;
use wdrr_scheduler_postgres::{TransactionRetryJitter, TransactionRetryPolicy};
#[derive(Default)]
pub struct Samples {
    pub calls: AtomicUsize,
    pub sampled: tokio::sync::Notify,
}
impl TransactionRetryJitter for Samples {
    fn next_jitter(&self) -> u64 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.sampled.notify_one();
        u64::MAX
    }
}
pub fn policy(samples: Arc<Samples>, attempts: u16, delay: Duration) -> TransactionRetryPolicy {
    TransactionRetryPolicy {
        max_attempts: NonZeroU16::new(attempts).unwrap(),
        backoff: RetryBackoff::new(delay, delay).unwrap(),
        jitter: samples,
    }
}
pub async fn snapshot(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('partitions', (SELECT jsonb_agg(p ORDER BY p.provider) FROM scheduler_partitions p), 'queues', (SELECT jsonb_agg(q ORDER BY q.ring_position) FROM scheduler_user_queues q), 'jobs', (SELECT jsonb_agg(j ORDER BY j.job_id) FROM scheduler_jobs j), 'capacity', (SELECT jsonb_agg(c) FROM scheduler_capacity c), 'rates', (SELECT jsonb_agg(r ORDER BY r.effective_user) FROM scheduler_user_rates r), 'outbox', (SELECT jsonb_agg(o ORDER BY o.delivery_id) FROM scheduler_outbox o), 'audit', (SELECT jsonb_agg(a ORDER BY a.audit_id) FROM scheduler_audit a))::text").fetch_one(&f.pool).await
}
pub async fn inject(
    f: &PostgresFixture,
    stage: &str,
    state: &str,
    failures: u16,
) -> Result<(), sqlx::Error> {
    let (table, event) = match stage {
        "outbox" => ("scheduler_outbox", "INSERT"),
        "audit" => ("scheduler_audit", "INSERT"),
        "audit-reporting" => ("scheduler_audit_reporting_deliveries", "UPDATE"),
        _ => panic!("unknown synthetic fault stage"),
    };
    assert!(["40001", "40P01", "23505"].contains(&state));
    sqlx::raw_sql(&format!("CREATE SEQUENCE outcome_retry_calls; CREATE FUNCTION outcome_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('outcome_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private database detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER outcome_retry_fault BEFORE {event} ON {table} FOR EACH ROW EXECUTE FUNCTION outcome_retry_fault()"))
        .execute(&f.pool).await?;
    Ok(())
}
pub async fn calls(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM outcome_retry_calls")
        .fetch_one(&f.pool)
        .await
}
