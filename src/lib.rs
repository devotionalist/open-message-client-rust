//! open-message Rust client (OM framing over TCP).
//!
//! Retries `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded` with
//! Lookup → reconnect (parity with open-message-client-go). `service_url` must be Proxy only.

mod admin;
mod consumer;
#[cfg(test)]
mod consumer_demux;
mod producer;
mod router;
mod wire;

pub use consumer::Consumer;
pub use producer::{Producer, ProducerOptions};
pub use router::{
    fnv1a32, MessageRouter, MessageRoutingMode, RoundRobinRouter, SinglePartitionRouter,
};

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex};

/// Per-consumer Message queue depth on one Client session.
const CONSUMER_INBOX_SIZE: usize = 256;
use tokio::task::JoinHandle;
use wire::{decode_read, encode_write, err, fields, retryable, types, Frame, Header};

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Protocol(String),
    #[error("timeout")]
    Timeout,
    #[error("auth failed")]
    AuthFailed,
}

pub type Result<T> = std::result::Result<T, Error>;

const CLIENT_VERSION: &str = "open-message-client-rust/0.1";
pub(crate) const MODE_EXCLUSIVE: &str = "Exclusive";
pub(crate) const INITIAL_EARLIEST: &str = "Earliest";

#[derive(Clone, Debug)]
pub struct Config {
    /// Proxy absolute address (`om://host:port` or bare `host:port`). Must not dial Broker data plane.
    pub service_url: String,
    /// Admin HTTP base for partition metadata (prefer Console/Proxy BFF when available).
    /// When empty, derived as `http://{service_url host}:8080`.
    pub admin_url: String,
    pub auth_token: String,
    pub max_retries: usize,
    pub dial_timeout: Duration,
    pub request_timeout: Duration,
    /// When true, force single `Send` frames. Default false → BatchSend is on.
    pub disable_batching: bool,
    /// Auto-flush window when batching (default 10ms).
    pub batch_linger: Duration,
    /// Max messages per BatchSend (default 32 when batching).
    pub batch_max_messages: usize,
    /// Max total payload bytes per BatchSend (`0` = unlimited).
    pub batch_max_bytes: usize,
}

const DEFAULT_BATCH_LINGER_MS: u64 = 10;
const DEFAULT_BATCH_MAX_MESSAGES: usize = 32;

impl Default for Config {
    fn default() -> Self {
        Self {
            service_url: "127.0.0.1:6650".into(),
            admin_url: String::new(),
            auth_token: String::new(),
            max_retries: 8,
            dial_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            disable_batching: false,
            batch_linger: Duration::from_millis(DEFAULT_BATCH_LINGER_MS),
            batch_max_messages: DEFAULT_BATCH_MAX_MESSAGES,
            batch_max_bytes: 0,
        }
    }
}

impl Config {
    /// Apply default BatchSend knobs unless [`Self::disable_batching`].
    fn normalize_batching(&mut self) {
        if self.disable_batching {
            return;
        }
        if self.batch_linger.is_zero() {
            self.batch_linger = Duration::from_millis(DEFAULT_BATCH_LINGER_MS);
        }
        if self.batch_max_messages == 0 {
            self.batch_max_messages = DEFAULT_BATCH_MAX_MESSAGES;
        }
    }

    fn batching(&self) -> bool {
        !self.disable_batching
    }

    fn batch_max_messages_effective(&self) -> usize {
        if self.batch_max_messages == 0 {
            DEFAULT_BATCH_MAX_MESSAGES
        } else {
            self.batch_max_messages.max(1)
        }
    }
}

/// Durable identity of a produced or consumed message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageId {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub batch_index: u32,
}

struct Shared {
    writer: Mutex<WriteHalf<TcpStream>>,
    read_task: Mutex<Option<JoinHandle<()>>>,
    wait: Mutex<HashMap<u64, oneshot::Sender<Frame>>>,
    /// consumerId → Message frames for that consumer on this connection.
    consumers: Mutex<HashMap<u64, mpsc::Sender<Frame>>>,
    req: AtomicU64,
    /// Pulsar-style: client-generated ids, unique within this client process / connection usage.
    producer_id_gen: AtomicU64,
    consumer_id_gen: AtomicU64,
    service_url: Mutex<String>,
    auth_token: String,
    max_retries: usize,
    dial_timeout: Duration,
    request_timeout: Duration,
    disable_batching: bool,
    batch_linger: Duration,
    batch_max_messages: usize,
    batch_max_bytes: usize,
}

pub struct Client {
    shared: Arc<Shared>,
    /// Bootstrap service URL (Proxy) for opening sibling partition clients.
    bootstrap_url: String,
    admin_url: String,
}

/// Normalize `service_url` / Lookup brokerUrl to a TCP dial target (`host:port`).
///
/// Prefer absolute `om://host:port`; also accepts bare `host:port` or `tcp://host:port`.
pub(crate) fn dial_addr(raw: &str) -> String {
    let s = raw.trim();
    let s = ["om://", "OM://", "tcp://", "TCP://"]
        .iter()
        .find_map(|p| s.strip_prefix(p))
        .unwrap_or(s);
    s.trim_end_matches('/').to_string()
}

fn backoff(attempt: usize) -> Duration {
    Duration::from_millis(50 * (attempt as u64 + 1))
}

impl Shared {
    /// Request/response round-trip on the current connection.
    ///
    /// Steps:
    /// 1. Allocate `request_id` and register a oneshot waiter.
    /// 2. Encode and write the frame under the writer lock.
    /// 3. Wait up to `request_timeout` for the matching response; on timeout drop the waiter.
    async fn round_trip(&self, type_: &str, body: Value, payload: &[u8]) -> Result<Frame> {
        let id = self.req.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = oneshot::channel();
        self.wait.lock().await.insert(id, tx);
        let header = Header {
            type_: type_.into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(body),
        };
        {
            let mut w = self.writer.lock().await;
            encode_write(&mut *w, &header, payload).await?;
        }
        match tokio::time::timeout(self.request_timeout, rx).await {
            Ok(Ok(fr)) => Ok(fr),
            Ok(Err(_)) => Err(Error::Protocol("response channel closed".into())),
            Err(_) => {
                self.wait.lock().await.remove(&id);
                Err(Error::Timeout)
            }
        }
    }

    /// Resolve topic Owner `brokerUrl` via Lookup.
    ///
    /// Steps: send Lookup → parse `brokerUrl` from body → normalize with [`dial_addr`].
    async fn lookup(&self, topic: &str) -> Result<String> {
        let body = json!({ fields::TOPIC: topic });
        let fr = self.round_trip(types::LOOKUP, body, &[]).await?;
        if let Some(code) = fr.header.broker_err.as_deref() {
            if code != err::OK && !code.is_empty() {
                if retryable(code) {
                    return Err(Error::Protocol(code.into()));
                }
                return Err(Error::Protocol(format!("lookup: {code}")));
            }
        }
        let url = fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::BROKER_URL))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if url.is_empty() {
            return Err(Error::Protocol("lookup: empty brokerUrl".into()));
        }
        Ok(dial_addr(&url))
    }

    /// Open a Producer on the current connection with a client-generated `producerId`.
    ///
    /// Steps: send Producer with `producer_id` → require Success echo of the same id (or accept broker echo).
    async fn open_producer(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
        producer_id: u64,
    ) -> Result<u64> {
        let body = json!({
            fields::TOPIC: topic,
            fields::PRODUCER_NAME: name,
            fields::ENABLE_IDEMPOTENCY: idempotent,
            fields::PRODUCER_ID: producer_id,
        });
        let fr = self.round_trip(types::PRODUCER, body, &[]).await?;
        if let Some(code) = fr.header.broker_err.as_deref() {
            if code != err::OK && !code.is_empty() {
                return Err(Error::Protocol(code.into()));
            }
        }
        Ok(fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::PRODUCER_ID))
            .and_then(|v| v.as_u64())
            .unwrap_or(producer_id))
    }
}

/// Arc-backed session ops (reconnect needs to spawn `read_loop` with `Arc<Shared>`).
pub(crate) trait SharedExt {
    async fn reconnect_arc(self: &Arc<Self>, addr: &str) -> Result<()>;
    async fn migrate_on_not_owner(self: &Arc<Self>, topic: &str, code: &str) -> Result<()>;
}

impl SharedExt for Shared {
    /// Dial `addr`, replace the live TCP session, and complete Connect.
    ///
    /// Steps:
    /// 1. Abort the old read task and drop pending waiters (they surface as channel closed).
    /// 2. TCP connect with `dial_timeout`; split stream; install writer; spawn read loop.
    /// 3. Update `service_url`; send Connect; map AuthFailed.
    async fn reconnect_arc(self: &Arc<Self>, addr: &str) -> Result<()> {
        let addr = dial_addr(addr);
        if addr.is_empty() {
            return Err(Error::Protocol("reconnect: empty addr".into()));
        }
        if let Some(h) = self.read_task.lock().await.take() {
            h.abort();
        }
        self.wait.lock().await.clear();

        let stream = tokio::time::timeout(self.dial_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Io)?;
        let (reader, writer) = tokio::io::split(stream);
        *self.writer.lock().await = writer;
        *self.service_url.lock().await = addr;

        let handle = tokio::spawn(read_loop(reader, Arc::clone(self)));
        *self.read_task.lock().await = Some(handle);

        let body = json!({
            fields::PROTOCOL_VERSION: 1,
            fields::CLIENT_VERSION: CLIENT_VERSION,
            fields::AUTH_TOKEN: self.auth_token,
        });
        let fr = self.round_trip(types::CONNECT, body, &[]).await?;
        if fr.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            return Err(Error::AuthFailed);
        }
        Ok(())
    }

    /// On `NotOwner`, Lookup and reconnect when the owner URL differs from the current session.
    ///
    /// Steps:
    /// 1. No-op unless `code` is NotOwner.
    /// 2. Lookup topic owner; if empty or same as current `service_url`, return.
    /// 3. [`Self::reconnect_arc`] to the new owner.
    async fn migrate_on_not_owner(self: &Arc<Self>, topic: &str, code: &str) -> Result<()> {
        if code != err::NOT_OWNER {
            return Ok(());
        }
        let url = match self.lookup(topic).await {
            Ok(u) => u,
            Err(_) => return Ok(()),
        };
        let current = self.service_url.lock().await.clone();
        if url.is_empty() || url == current {
            return Ok(());
        }
        self.reconnect_arc(&url).await
    }
}

impl Client {
    /// Dial `service_url` and complete Connect.
    ///
    /// Steps: normalize URL → TCP connect → spawn read loop → Connect handshake.
    pub async fn connect(mut cfg: Config) -> Result<Self> {
        cfg.service_url = dial_addr(&cfg.service_url);
        cfg.normalize_batching();
        if cfg.service_url.is_empty() {
            return Err(Error::Protocol(
                "service_url required (Proxy host:port)".into(),
            ));
        }
        let stream = tokio::time::timeout(cfg.dial_timeout, TcpStream::connect(&cfg.service_url))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Io)?;
        let (reader, writer) = tokio::io::split(stream);
        let batch_max_messages = if cfg.batching() {
            cfg.batch_max_messages_effective()
        } else {
            0
        };
        let batch_linger = if cfg.batching() {
            cfg.batch_linger
        } else {
            Duration::ZERO
        };
        let shared = Arc::new(Shared {
            writer: Mutex::new(writer),
            read_task: Mutex::new(None),
            wait: Mutex::new(HashMap::new()),
            consumers: Mutex::new(HashMap::new()),
            req: AtomicU64::new(0),
            producer_id_gen: AtomicU64::new(0),
            consumer_id_gen: AtomicU64::new(0),
            service_url: Mutex::new(cfg.service_url.clone()),
            auth_token: cfg.auth_token,
            max_retries: cfg.max_retries,
            dial_timeout: cfg.dial_timeout,
            request_timeout: cfg.request_timeout,
            disable_batching: cfg.disable_batching,
            batch_linger,
            batch_max_messages,
            batch_max_bytes: cfg.batch_max_bytes,
        });
        let handle = tokio::spawn(read_loop(reader, Arc::clone(&shared)));
        *shared.read_task.lock().await = Some(handle);

        let bootstrap_url = cfg.service_url.clone();
        let admin_url = cfg.admin_url.clone();
        let client = Self {
            shared,
            bootstrap_url,
            admin_url,
        };
        let body = json!({
            fields::PROTOCOL_VERSION: 1,
            fields::CLIENT_VERSION: CLIENT_VERSION,
            fields::AUTH_TOKEN: client.shared.auth_token,
        });
        let fr = client.shared.round_trip(types::CONNECT, body, &[]).await?;
        if fr.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            return Err(Error::AuthFailed);
        }
        Ok(client)
    }

    /// Lookup topic owner URL (normalized host:port).
    pub async fn lookup(&self, topic: &str) -> Result<String> {
        self.shared.lookup(topic).await
    }
}

impl Shared {
    /// Allocate the Message queue for `consumer_id` before Subscribe is sent.
    ///
    /// Steps:
    /// 1. Create a bounded channel of [`CONSUMER_INBOX_SIZE`].
    /// 2. Store the sender under `consumer_id` so the read loop can demux later Message frames.
    /// 3. Return the receiver to the TopicReader that will drain this consumer.
    ///
    /// Registering before Subscribe closes the race where a push arrives with SubscribeSuccess.
    /// Call once per Subscribe attempt group; a second call for the same id replaces the queue.
    pub(crate) async fn register_consumer(&self, consumer_id: u64) -> mpsc::Receiver<Frame> {
        let mut map = self.consumers.lock().await;
        let (tx, rx) = mpsc::channel(CONSUMER_INBOX_SIZE);
        map.insert(consumer_id, tx);
        rx
    }

    /// Move the Message queue when SubscribeSuccess echoes a different consumer id.
    ///
    /// Steps: no-op when `new_id` is 0 or equal to `old_id`; otherwise re-key the sender.
    pub(crate) async fn rebind_consumer(&self, old_id: u64, new_id: u64) {
        if new_id == 0 || new_id == old_id {
            return;
        }
        let mut map = self.consumers.lock().await;
        if let Some(tx) = map.remove(&old_id) {
            map.insert(new_id, tx);
        }
    }

    /// Drop the Message queue for `consumer_id` after Subscribe fails.
    pub(crate) async fn unregister_consumer(&self, consumer_id: u64) {
        self.consumers.lock().await.remove(&consumer_id);
    }

    /// Route one Message frame to the queue registered for body `consumerId`.
    ///
    /// Steps:
    /// 1. Read `consumerId` from the frame body (missing → 0).
    /// 2. Look up that consumer's sender; drop the frame when none is registered.
    /// 3. Await send so a full per-consumer queue applies connection backpressure.
    async fn deliver_message(&self, fr: Frame) {
        let cid = fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::CONSUMER_ID))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let tx = self.consumers.lock().await.get(&cid).cloned();
        if let Some(tx) = tx {
            let _ = tx.send(fr).await;
        }
    }
}

/// Decode a Message frame into the public [`Message`] shape (ledger/entry/batchIndex + payload).
pub(crate) fn message_from_frame(fr: Frame) -> Message {
    let body = fr.header.body.unwrap_or(Value::Null);
    let batch_index = body
        .get(fields::BATCH_INDEX)
        .and_then(|v| v.as_u64())
        .map(|v| v as u32);
    Message {
        ledger_id: body
            .get(fields::LEDGER_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        entry_id: body
            .get(fields::ENTRY_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        batch_index,
        payload: fr.payload,
        topic: None,
        partition: None,
    }
}

async fn read_loop(mut reader: ReadHalf<TcpStream>, shared: Arc<Shared>) {
    loop {
        match decode_read(&mut reader).await {
            Ok(fr) => {
                if fr.header.type_ == types::MESSAGE {
                    shared.deliver_message(fr).await;
                    continue;
                }
                let id = fr.header.request_id;
                if let Some(tx) = shared.wait.lock().await.remove(&id) {
                    let _ = tx.send(fr);
                }
            }
            Err(_) => break,
        }
    }
}

/// Delivered payload with MessageID (`ledgerId`, `entryId`[, `batchIndex`]).
#[derive(Debug, Clone)]
pub struct Message {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub batch_index: Option<u32>,
    pub payload: Vec<u8>,
    /// Physical topic that delivered this message.
    pub topic: Option<String>,
    /// Shard index within the logical topic (Some(0) when single-shard).
    pub partition: Option<usize>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use wire::{decode_read, encode_write, Header};

    #[test]
    fn dial_addr_strips_schemes() {
        assert_eq!(dial_addr("om://host:6650"), "host:6650");
        assert_eq!(dial_addr("tcp://host:6650/"), "host:6650");
        assert_eq!(dial_addr("  host:6650  "), "host:6650");
    }

    #[tokio::test]
    async fn frame_roundtrip() {
        let (mut client, mut server) = tokio::io::duplex(1024);
        let header = Header {
            type_: types::CONNECT.into(),
            request_id: 7,
            correlation: None,
            broker_err: None,
            body: Some(json!({fields::PROTOCOL_VERSION:1, fields::CLIENT_VERSION:"test"})),
        };
        encode_write(&mut client, &header, b"hi").await.unwrap();
        let fr = decode_read(&mut server).await.unwrap();
        assert_eq!(fr.header.type_, types::CONNECT);
        assert_eq!(fr.header.request_id, 7);
        assert_eq!(fr.payload, b"hi");
    }
}
