# open-message-client-rust

open-message official **Rust** client (OM framing over TCP / Tokio).

Sibling SDK: [go](https://github.com/devotionalist/open-message-client-go).

## Install

```toml
[dependencies]
open-message-client = { git = "https://github.com/devotionalist/open-message-client-rust" }
```

## Usage

```rust
use open_message_client::{Client, Config};

let mut cfg = Config::default();
cfg.service_url = "om://proxy.example:6650".into(); // absolute Proxy URL
cfg.auth_token = std::env::var("OM_AUTH_TOKEN").unwrap_or_default();
let client = Client::connect(cfg).await?;
let p = client.create_producer("tenant/ns/topic", "p1", true).await?;
let (ledger_id, entry_id) = p.send(b"hello").await?;
let co = client.subscribe("tenant/ns/topic", "sub", "Exclusive").await?;
co.flow(10).await?;
let msg = client.receive().await?;
co.ack_cumulative(msg.ledger_id, msg.entry_id as i64).await?;
```

## API (v0.1)

`Client::connect` · `lookup` · `create_producer` / `Producer::send` · `subscribe` / `Consumer::flow` / `Client::receive` / `Consumer::ack_cumulative`

**Retries** (default `max_retries=8`): `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded`. On `NotOwner`, the client Lookups the owner and reconnects (then re-opens the Producer on `send`). Prefer Proxy `service_url` so planned Drain is mostly absorbed at the edge.

Do **not** claim exactly-once.

## Develop

```bash
cargo test
```

## License

Apache-2.0
