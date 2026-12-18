use open_message_client::{Client, Config};
use std::env;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut cfg = Config::default();
    cfg.service_url = env::var("OM_SERVICE_URL").unwrap_or_else(|_| "127.0.0.1:6650".into());
    cfg.auth_token = env::var("OM_AUTH_TOKEN").unwrap_or_default();
    cfg.request_timeout = Duration::from_secs(20);
    // Optional client batching (N messages → one ledger entry):
    // cfg.batch_linger = Duration::from_millis(10);
    // cfg.batch_max_messages = 32;

    let topic = env::var("OM_TOPIC").unwrap_or_else(|_| "public/default/demo-rust".into());
    let sub = env::var("OM_SUB").unwrap_or_else(|_| "demo-sub-rust".into());
    let client = Client::connect(cfg).await?;

    let p = client
        .create_producer(&topic, "demo-producer-rust", true)
        .await?;
    let mid = p.send(b"hello-open-message").await?;
    println!(
        "receipt ledger={} entry={} batchIndex={}",
        mid.ledger_id, mid.entry_id, mid.batch_index
    );
    p.flush().await;

    let co = client.subscribe(&topic, &sub, "Exclusive").await?;
    co.flow(10).await?;
    let msg = client.receive().await?;
    println!(
        "got {:?} at {}:{} batchIndex={:?}",
        String::from_utf8_lossy(&msg.payload),
        msg.ledger_id,
        msg.entry_id,
        msg.batch_index
    );
    co.ack_cumulative(msg.ledger_id, msg.entry_id as i64).await?;
    println!("customer-acceptance: PASS");
    Ok(())
}
