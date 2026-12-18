# open-message-client-rust

open-message official **Rust** client (OM framing over TCP / Tokio).

Sibling SDK: [go](https://github.com/devotionalist/open-message-client-go).

Protocol: [open-message wire](https://github.com/devotionalist/open-message/blob/master/docs/zh/develop/design/21-wire-protocol.md)  
User docs: [produce](https://github.com/devotionalist/open-message/blob/master/docs/zh/usage/user/produce.md).

## Install

```toml
[dependencies]
open-message-client = { git = "https://github.com/devotionalist/open-message-client-rust" }
```

## Usage

```rust
use open_message_client::{Client, Config};
use std::time::Duration;

let mut cfg = Config::default();
cfg.service_url = "om://proxy.example:6650".into(); // absolute Proxy URL
cfg.auth_token = std::env::var("OM_AUTH_TOKEN").unwrap_or_default();
// Optional client batching (N messages → one ledger entry):
// cfg.batch_linger = Duration::from_millis(10);
// cfg.batch_max_messages = 32;
let client = Client::connect(cfg).await?;
let p = client.create_producer("tenant/ns/topic", "p1", true).await?;
let mid = p.send(b"hello").await?;
// mid.ledger_id, mid.entry_id, mid.batch_index
p.flush().await;
let co = client.subscribe("tenant/ns/topic", "sub", "Exclusive").await?;
co.flow(10).await?;
let msg = client.receive().await?;
co.ack_cumulative(msg.ledger_id, msg.entry_id as i64).await?;
```

## BatchSend

When `batch_linger > 0` or `batch_max_messages > 1`, `send` coalesces into wire `BatchSend`.
The Broker packs N bodies into **one** ledger entry; receipts share `(ledgerId, entryId)` with `batchIndex`.
Call `flush()` to drain a partial linger buffer.

## API (v0.1)

`Client::connect` · `lookup` · `create_producer` / `Producer::send` / `flush` · `subscribe` / `Consumer::flow` / `Client::receive` / `Consumer::ack_cumulative`

**Retries** (default `max_retries=8`): `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded`. On `NotOwner`, the client Lookups the owner and reconnects (then re-opens the Producer on `send`). Prefer Proxy `service_url` so planned Drain is mostly absorbed at the edge.

Do **not** claim exactly-once.

## Develop

```bash
cargo test
cargo run --example produce_consume
```

## License

Apache-2.0
