//! Local contract fixture only; synthetic credentials are not a production policy.
#[path = "../tests/support/mod.rs"]
mod support;
use std::io::{self, BufRead};
use wdrr_scheduler_core::{
    ActorId, DisplayAlias, EffectiveUserId, NamespaceId, PartitionKey, ProviderId, TenantId,
};
use wdrr_scheduler_postgres::PostgresDisplayAliasRepository;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let interactive = std::env::args().any(|arg| arg == "--interactive");
    let (fixture, router) = support::setup_lifecycle().await?;
    let router = router
        .merge(support::outbox_router(&fixture.pool).reset_fallback())
        .merge(support::reconciliation_router(&fixture.pool, true).reset_fallback())
        .merge(support::capacity_router(&fixture.pool, true).reset_fallback())
        .merge(support::eligibility_router(&fixture.pool).reset_fallback())
        .merge(support::metrics_router(&fixture.pool).reset_fallback())
        .merge(support::user_rate_router(&fixture.pool).reset_fallback());
    // Synthetic delivery observations exercise nonempty pages without executing
    // application handlers or publishing real events.
    for version in [1_i64, 3] {
        sqlx::query("INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body) VALUES ($1,'sample-job',$2,'job.updated',1,$3)")
            .bind(format!("synthetic-delivery-{version}"))
            .bind(version)
            .bind(b"synthetic-event-body".to_vec())
            .execute(&fixture.pool).await?;
    }
    // Equal-time global keys preserve microseconds and expose claimed/exhausted
    // oldest-prefix observations independently from later terminal events.
    sqlx::query("UPDATE scheduler_outbox SET created_at='1969-12-31T23:59:59.999999Z'")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=1,claim_expires_at=clock_timestamp()+interval '1 hour' WHERE transition_version=1").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_outbox SET claim_generation=9223372036854775807 WHERE transition_version=3").execute(&fixture.pool).await?;
    // A synthetic future retry makes the inspect/wake/repeat flow deterministic.
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait', transition_version=3, previous_attempts=1, ready_at=clock_timestamp()+interval '1 hour' WHERE job_id='sample-job'")
        .execute(&fixture.pool).await?;
    // Empty queues expose a null head in dispatch diagnostics.
    sqlx::query("INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,weight) VALUES ('sample','tenant','provider','empty',1)")
        .execute(&fixture.pool).await?;
    // A second FIFO item exercises expiry after cancellation advances the head.
    sqlx::query("INSERT INTO scheduler_jobs (job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) VALUES ('due-job','sample','tenant','provider','user',2,'due-request',1,'inline',1,''::bytea,'pending',clock_timestamp()-interval '1 minute')").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_user_queues SET pending_count=2,next_sequence=3 WHERE effective_user='user'").execute(&fixture.pool).await?;
    sqlx::query("UPDATE scheduler_partitions SET pending_count=2")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=2")
        .execute(&fixture.pool)
        .await?;
    // A separate held FIFO deliberately carries head/count drift. Legacy job
    // workflows run first; scoped repair later detects and fixes only this FIFO.
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count,deficit,visit_funded,held) VALUES ('sample','tenant','provider','repair-user',1,3,2,3,2,true,true)").execute(&fixture.pool).await?;
    for sequence in [1_i64, 2] {
        sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) VALUES ($1,'sample','tenant','provider','repair-user',$2,$1,1,'inline',1,''::bytea,'pending',clock_timestamp()+interval '1 hour')").bind(format!("repair-job-{sequence}")).bind(sequence).execute(&fixture.pool).await?;
    }
    let aliases = PostgresDisplayAliasRepository::new(fixture.pool.clone());
    let partition = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("provider")?,
    );
    let actor = ActorId::new("synthetic-fixture")?;
    aliases
        .set_provider_alias(
            &partition,
            Some(&DisplayAlias::new("Sample provider")?),
            &actor,
        )
        .await?;
    let alias = DisplayAlias::new("Sample imports")?;
    for user in ["user", "repair-user"] {
        aliases
            .set_user_alias(
                &partition,
                &EffectiveUserId::new(user)?,
                Some(&alias),
                &actor,
            )
            .await?;
    }
    sqlx::query("UPDATE scheduler_partitions SET pending_count=5")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count=5")
        .execute(&fixture.pool)
        .await?;
    // Three independent existing shared policies, with a retained synthetic anchor.
    sqlx::query("INSERT INTO scheduler_user_rates (scope,namespace,tenant,provider,effective_user,start_interval_us,last_start_at,next_allowed_at) VALUES ('namespace','sample','','','user',1000,'2020-01-01 00:00:00+00','2020-01-01 00:00:00.001+00'), ('tenant','sample','tenant','','user',1000,'2020-01-01 00:00:00+00','2020-01-01 00:00:00.001+00'), ('provider','sample','tenant','provider','user',1000,'2020-01-01 00:00:00+00','2020-01-01 00:00:00.001+00')").execute(&fixture.pool).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("http://{}", listener.local_addr()?);
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = io::stdin().lock().lines().next();
        let _ = stop.send(());
    });
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = shutdown.await;
        })
        .await?;
    if interactive {
        return Ok(());
    }
    let audit: (i64, i64, bool) = sqlx::query_as("SELECT count(*), count(DISTINCT user_rate_scope), bool_and(scope='user-rate' AND namespace='sample' AND effective_user='user' AND actor='authenticated-user-rate-actor' AND reason='maintenance' AND previous_user_interval_us=1000 AND corrected_user_interval_us=2000 AND previous_user_rate_version=1 AND corrected_user_rate_version=2 AND user_rate_last_start_at='2020-01-01 00:00:00+00'::timestamptz) FROM scheduler_audit WHERE action='user-rate-changed'").fetch_one(&fixture.pool).await?;
    assert_eq!(
        audit,
        (3, 3, true),
        "live shared-policy audit must reflect one authenticated change per exact key"
    );
    eprintln!("Verified three exact shared user-rate audits; repeats and denials added none.");
    let alias_audits: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT action, effective_user, reason FROM scheduler_audit WHERE actor = 'authenticated-operator' \
         AND action IN ('provider-display-alias-set', 'user-display-alias-set') ORDER BY audit_id",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        alias_audits,
        [
            (
                "provider-display-alias-set".into(),
                None,
                Some("update display name".into())
            ),
            (
                "user-display-alias-set".into(),
                Some("user".into()),
                Some("update display name".into())
            ),
            (
                "user-display-alias-set".into(),
                Some("user".into()),
                Some("remove display name".into())
            ),
        ]
    );
    drop(fixture);
    Ok(())
}
