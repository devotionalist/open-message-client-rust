//! Same Client produces and consumes two topics (Message demux by consumerId).

use open_message_client::{Client, Config, ProducerOptions};
use std::env;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut cfg = Config::default();
    cfg.service_url = env::var("OM_SERVICE_URL").unwrap_or_else(|_| "127.0.0.1:6650".into());
    cfg.admin_url = env::var("OM_ADMIN_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    cfg.auth_token = env::var("OM_AUTH_TOKEN").unwrap_or_default();
    cfg.request_timeout = Duration::from_secs(20);

    let base = env::var("OM_TOPIC").unwrap_or_else(|_| "public/default/demo-rust".into());
    let sub = env::var("OM_SUB").unwrap_or_else(|_| "multi-sub-rust".into());
    let t1 = format!("{base}-a");
    let t2 = format!("{base}-b");
    let client = Client::connect(cfg).await?;

    let p1 = client
        .create_producer(&t1, "multi-p1-rust", true, ProducerOptions::default())
        .await?;
    let p2 = client
        .create_producer(&t2, "multi-p2-rust", true, ProducerOptions::default())
        .await?;
    p1.send(b"from-a").await?;
    p2.send(b"from-b").await?;
    p1.flush().await;
    p2.flush().await;

    let mut c1 = client
        .subscribe(&t1, &format!("{sub}-a"), "Exclusive")
        .await?;
    let mut c2 = client
        .subscribe(&t2, &format!("{sub}-b"), "Exclusive")
        .await?;
    c1.flow(10).await?;
    c2.flow(10).await?;
    let m1 = c1.receive().await?;
    let m2 = c2.receive().await?;
    if m1.payload != b"from-a" || m2.payload != b"from-b" {
        return Err(format!(
            "demux mismatch a={:?} b={:?}",
            String::from_utf8_lossy(&m1.payload),
            String::from_utf8_lossy(&m2.payload)
        )
        .into());
    }
    c1.ack_cumulative(&m1).await?;
    c2.ack_cumulative(&m2).await?;
    println!("multi-topic-acceptance: PASS");
    Ok(())
}
