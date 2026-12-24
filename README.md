# open-message-client-rust

[![ci](https://github.com/devotionalist/open-message-client-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/devotionalist/open-message-client-rust/actions/workflows/ci.yml?query=branch%3Amain)

open-message official **Rust** client (OM framing over TCP / Tokio).

Sibling SDK: [go](https://github.com/devotionalist/open-message-client-go).

Protocol: [open-message wire](https://github.com/devotionalist/open-message/blob/master/docs/zh/develop/design/21-wire-protocol.md)  
User docs: [produce](https://github.com/devotionalist/open-message/blob/master/docs/zh/usage/user/produce.md).

## Install

```toml
[dependencies]
open-message-client = { git = "https://github.com/devotionalist/open-message-client-rust" }
```

## Layout

| Module | Role |
|---|---|
| `lib` | Config, Client, Connect, Lookup, Message |
| `producer` | `create_producer` / `send` / `send_with_key` |
| `consumer` | `subscribe` / `flow` / `receive` / `ack` |
| `router` | Key / round-robin routing |
| `wire` | Framing |

`create_producer` / `subscribe` use the **logical topic** on one Proxy session; partition fan-out is handled by Proxy. The same Client may open multiple producers and consumers; Message frames are demuxed by `consumerId`.

## Usage

```rust
use open_message_client::{Client, Config, ProducerOptions};

let mut cfg = Config::default();
cfg.service_url = "om://proxy.example:6650".into(); // required: Proxy only
cfg.auth_token = std::env::var("OM_AUTH_TOKEN").unwrap_or_default();
// Batching ON by default. Opt out: cfg.disable_batching = true;
let client = Client::connect(cfg).await?;
let p = client
    .create_producer("tenant/ns/topic", "p1", true, ProducerOptions::default())
    .await?;
let mid = p.send(b"hello").await?;
p.send_with_key(Some(b"order-1"), b"payload").await?;
p.flush().await;

let mut co = client.subscribe("tenant/ns/topic", "sub", "Exclusive").await?;
co.flow(10).await?;
let msg = co.receive().await?;
co.ack_cumulative(&msg).await?;
```

## API (v0.1)

`Client::connect` · `lookup` · `create_producer` / `send` / `send_with_key` / `flush` · `subscribe` / `flow` / `receive` / `ack_cumulative`

**Retries** (default `max_retries=8`): `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded`.  
`service_url` **must** be Proxy — do not dial Broker.

Do **not** claim exactly-once.

## Develop

```bash
cargo test
cargo run --example produce_consume
```

## License

Apache-2.0
