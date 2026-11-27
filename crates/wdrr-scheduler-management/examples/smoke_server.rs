//! Local contract fixture only; synthetic credentials are not a production policy.
#[path = "../tests/support/mod.rs"]
mod support;
use std::io::{self, BufRead};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
    // Synthetic delivery observations exercise nonempty pages without executing
    // application handlers or publishing real events.
    for version in [1_i64, 3] {
        sqlx::query("INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body) VALUES ($1,'sample-job',$2,'job.updated',1,$3)")
            .bind(format!("synthetic-delivery-{version}"))
            .bind(version)
            .bind(b"synthetic-event-body".to_vec())
            .execute(&fixture.pool).await?;
    }
    // A synthetic future retry makes the inspect/wake/repeat flow deterministic.
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait', transition_version=3, previous_attempts=1, ready_at=clock_timestamp()+interval '1 hour' WHERE job_id='sample-job'")
        .execute(&fixture.pool).await?;
    // Empty queues expose a null head in dispatch diagnostics.
    sqlx::query("INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,weight) VALUES ('sample','tenant','provider','empty',1)")
        .execute(&fixture.pool).await?;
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
    drop(fixture);
    Ok(())
}
