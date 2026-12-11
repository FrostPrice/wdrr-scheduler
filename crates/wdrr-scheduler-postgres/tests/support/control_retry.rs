//! Synthetic live scheduling state for desired-state control retry tests.
use super::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::migrate_postgres;
pub fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
pub fn actor() -> ActorId {
    ActorId::new("operator").unwrap()
}
pub fn reason() -> ErrorCode {
    ErrorCode::new("maintenance").unwrap()
}
pub async fn fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::raw_sql(
        "INSERT INTO scheduler_capacity(max_pending,pending_count) \
        VALUES (10,2); \
        INSERT INTO scheduler_partitions(namespace,tenant,\
        provider,default_weight,user_rate_scope,\
        user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,\
        max_inline_payload_bytes,max_pending,max_user_pending,\
        provider_start_interval_us,max_in_flight,max_unstarted,pending_count,in_flight,unstarted,\
        provider_next_slot_at) \
        VALUES ('sample','tenant','provider',1,\
        'provider',1,2,4,4,8,16,\
        10,10,1,3,2,2,1,1,\
        clock_timestamp()+interval '1 hour'); \
        INSERT INTO scheduler_user_queues(namespace,tenant,provider,\
        effective_user,next_sequence,\
        head_sequence,weight,pending_count,deficit,visit_funded) \
        VALUES ('sample','tenant','provider','user',3,1,1,2,3,true); \
        INSERT INTO scheduler_user_rates(scope,namespace,tenant,provider,effective_user,\
        start_interval_us,next_allowed_at) \
        VALUES ('provider','sample','tenant','provider','user',1,\
        clock_timestamp()+interval '1 hour'); \
        INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,\
        application_reference,cost,\
        payload_kind,payload_version,payload_bytes,state,expires_at,\
        lease_owner,lease_token,claimed_at,lease_expires_at,handoff_expires_at) \
        VALUES ('job-a','sample','tenant','provider','user',1,'request-a',1,\
        'inline',1,''::bytea,'leased',\
        clock_timestamp()+interval '2 hours',\
        'worker','token',\
        clock_timestamp(),\
        clock_timestamp()+interval '1 hour',\
        clock_timestamp()+interval '30 minutes'),\
        ('job-b','sample','tenant','provider','user',2,'request-b',1,\
        'inline',1,''::bytea,'pending',\
        clock_timestamp()+interval '2 hours',NULL,NULL,NULL,NULL,NULL)",
    )
    .execute(&f.pool)
    .await?;
    Ok(f)
}
// Some fixture consumers use policy-specific projections instead.
#[allow(dead_code)]
pub async fn preserved(f: &PostgresFixture, mode: bool) -> Result<String, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),\
        'queues',(SELECT jsonb_agg(to_jsonb(q) - \
        CASE WHEN $1 THEN ARRAY[]::text[] ELSE ARRAY['held','weight'] END \
        ORDER BY ring_position) \
        FROM scheduler_user_queues q),\
        'partitions',(SELECT jsonb_agg(to_jsonb(p) - \
        CASE WHEN $1 THEN ARRAY['mode'] ELSE ARRAY[]::text[] END \
        ORDER BY provider) \
        FROM scheduler_partitions p),\
        'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),\
        'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),\
        'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text",
    )
    .bind(mode)
    .fetch_one(&f.pool)
    .await
}
