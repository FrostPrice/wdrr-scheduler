//! Retained scheduling state around a policy-specific field change.
use super::postgres::PostgresFixture;
pub async fn preserved(f: &PostgresFixture, fields: &[&str]) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(to_jsonb(p)-$1::text[] ORDER BY provider) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").bind(fields).fetch_one(&f.pool).await
}
