//! Synthetic expired-lease fixtures and per-pass assertions.
use super::postgres::PostgresFixture;
use std::num::NonZeroU16;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::migrate_postgres;
pub async fn fixture(
    started: bool,
    second: bool,
) -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let leases = if second { 2_i32 } else { 1 };
    sqlx::query("INSERT INTO scheduler_capacity (max_pending,pending_count) VALUES (10,$1)")
        .bind(i64::from(leases * 2))
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted,pending_count,in_flight,unstarted) VALUES ('sample','tenant','provider',1,'provider',1,2,1,2,2,16,10,10,1,2,2,$1,$2,$3)").bind(i64::from(leases*2)).bind(leases).bind(if started {0} else {leases}).execute(&f.pool).await?;
    for user in if second { vec!["a", "b"] } else { vec!["a"] } {
        sqlx::query("INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count,deficit,visit_funded) VALUES ('sample','tenant','provider',$1,3,1,1,2,0,false)").bind(user).execute(&f.pool).await?;
        sqlx::query("INSERT INTO scheduler_jobs (job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at,lease_owner,lease_token,claimed_at,lease_expires_at,handoff_expires_at,attempt_started_at,previous_attempts) VALUES ($1,'sample','tenant','provider',$2,1,$1,1,'inline',1,''::bytea,'leased',clock_timestamp()+interval '1 hour','worker',$3,clock_timestamp()-interval '5 minutes',clock_timestamp()-($4::bigint*interval '1 minute'),clock_timestamp()-($5::bigint*interval '1 minute'),CASE WHEN $6 THEN clock_timestamp()-interval '4 minutes' END,$7)")
            .bind(format!("job-{user}")).bind(user).bind(format!("token-{user}")).bind(if user=="a" {2_i64} else {1}).bind(if user=="a" {4_i64} else {3}).bind(started).bind(i32::from(started)).execute(&f.pool).await?;
        sqlx::query("INSERT INTO scheduler_jobs (job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) VALUES ($1,'sample','tenant','provider',$2,2,$1,1,'inline',1,''::bytea,'pending',clock_timestamp()+interval '1 hour')").bind(format!("after-{user}")).bind(user).execute(&f.pool).await?;
    }
    Ok(f)
}
pub fn one() -> NonZeroU16 {
    NonZeroU16::new(1).unwrap()
}
pub async fn inject_second(f: &PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::raw_sql("CREATE SEQUENCE outcome_retry_calls; CREATE FUNCTION recovery_second_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.job_id = 'job-b' AND nextval('outcome_retry_calls') <= 10 THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$; CREATE TRIGGER recovery_second_fault BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION recovery_second_fault()").execute(&f.pool).await?;
    Ok(())
}
pub async fn totals(f: &PostgresFixture) -> Result<(i64, i32, i32, i64, i64, i64), sqlx::Error> {
    sqlx::query_as("SELECT p.pending_count,p.in_flight,p.unstarted,c.pending_count,(SELECT count(*) FROM scheduler_outbox),(SELECT count(*) FROM scheduler_audit) FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&f.pool).await
}
pub fn cancellation() -> CancellationCommand {
    CancellationCommand {
        job_id: JobId::new("job-a").unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("requested").unwrap(),
    }
}
pub fn event() -> CancellationEvent {
    CancellationEvent {
        event_type: EventType::new("job.terminal").unwrap(),
        payload_version: one(),
        body: vec![7, 8],
    }
}
