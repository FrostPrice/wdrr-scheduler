//! Local contract fixture only; synthetic credentials are not a production policy.
#[path = "../tests/support/mod.rs"]
mod support;
use std::io::{self, BufRead};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (fixture, router) = support::setup().await?;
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
