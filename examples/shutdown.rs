//! Graceful shutdown on Ctrl-C or SIGTERM: stop fetching, let running jobs finish within a
//! grace period, and fail whatever is still running after it.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example shutdown
//! ```

use std::time::Duration;

use pg_boss::{HandlerError, PgBoss, QueueOptions, SendOptions, StopOptions, WorkOptions};
use serde_json::Value;

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";
const GRACE: Duration = Duration::from_secs(20);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;
    boss.create_queue("slow", QueueOptions::default()).await?;
    boss.send("slow", None, SendOptions::default()).await?;

    boss.work(
        "slow",
        WorkOptions::default(),
        |jobs| async move {
            let signal = jobs[0].signal().clone();
            // Long work that stops early when the worker gives the job up.
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(60)) => {}
                () = signal.cancelled() => println!("cancelled: {:?}", signal.reason()),
            }
            Ok::<Value, HandlerError>(Value::Null)
        },
    )
    .await?;

    shutdown_signal().await;
    println!("stopping, waiting up to {GRACE:?} for running jobs");
    let options = StopOptions::default().timeout(GRACE);
    boss.stop_with(options).await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
