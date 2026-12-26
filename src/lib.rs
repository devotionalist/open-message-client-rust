//! open-message Rust client (OM framing over TCP).
//!
//! Retries `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded` by
//! reconnecting to the original Proxy URL and restoring live producers/consumers
//! (parity with open-message-client-go). `service_url` must be Proxy only.

mod consumer;
#[cfg(test)]
mod consumer_demux;
mod entry;
mod producer;
#[cfg(test)]
mod reconnect;
mod router;
mod wire;

pub use consumer::{Consumer, DeadLetterPolicy};
pub use producer::{Producer, ProducerOptions};
pub use router::{
    fnv1a32, MessageRouter, MessageRoutingMode, RoundRobinRouter, SinglePartitionRouter,
};

use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex};

/// Per-consumer Message queue depth on one Client session (Pulsar `receiverQueueSize`).
pub(crate) const CONSUMER_INBOX_SIZE: usize = 1000;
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
    /// Application `Config` does not include an Admin URL.
    pub service_url: String,
    pub auth_token: String,
    pub max_retries: usize,
    pub dial_timeout: Duration,
    pub request_timeout: Duration,
    /// How long Send/Subscribe/Ack keep retrying retryable failures (default 45s).
    pub retry_timeout: Duration,
    /// When true, force single `Send` frames. Default false → BatchSend is on.
    pub disable_batching: bool,
    /// Auto-flush window when batching (default 10ms).
    pub batch_linger: Duration,
    /// Max messages per BatchSend (Pulsar default 1000 when batching).
    pub batch_max_messages: usize,
    /// Max total payload bytes per BatchSend (Pulsar default 128 KiB; `0` after
    /// [`Config::default`] is replaced with that default when batching is on).
    pub batch_max_bytes: usize,
}

const DEFAULT_BATCH_LINGER_MS: u64 = 10;
const DEFAULT_BATCH_MAX_MESSAGES: usize = 1000;
const DEFAULT_BATCH_MAX_BYTES: usize = 128 * 1024;

impl Default for Config {
    fn default() -> Self {
        Self {
            service_url: "127.0.0.1:6650".into(),
            auth_token: String::new(),
            max_retries: 8,
            dial_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            retry_timeout: Duration::from_secs(45),
            disable_batching: false,
            batch_linger: Duration::from_millis(DEFAULT_BATCH_LINGER_MS),
            batch_max_messages: DEFAULT_BATCH_MAX_MESSAGES,
            batch_max_bytes: DEFAULT_BATCH_MAX_BYTES,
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
        if self.batch_max_bytes == 0 {
            self.batch_max_bytes = DEFAULT_BATCH_MAX_BYTES;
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

/// Durable header carried with a business message (design 21 §4.2.1).
///
/// Frame `request_id` is hop-local and is not part of this header.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageHeader {
    pub partition_key: Option<String>,
    pub ordering_key: Option<String>,
    pub properties: BTreeMap<String, String>,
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
    retry_timeout: Duration,
    disable_batching: bool,
    batch_linger: Duration,
    batch_max_messages: usize,
    batch_max_bytes: usize,
    /// Original Proxy address; reconnect always returns here.
    bootstrap_url: String,
    live_producers: Mutex<HashMap<u64, LiveProducer>>,
    live_consumers: Mutex<HashMap<u64, LiveConsumer>>,
    conn_dead: AtomicBool,
    restoring: AtomicBool,
    reconnect_lock: Mutex<()>,
}

/// Producer identity remembered for session restore after reconnect.
#[derive(Clone)]
pub(crate) struct LiveProducer {
    pub topic: String,
    pub name: String,
    pub idempotent: bool,
    pub require_existing: bool,
}

/// Consumer identity remembered for session restore after reconnect.
#[derive(Clone)]
pub(crate) struct LiveConsumer {
    pub topic: String,
    pub sub: String,
    pub mode: String,
    pub last_flow: i32,
}

pub struct Client {
    shared: Arc<Shared>,
    /// Bootstrap service URL (Proxy) for opening sibling partition clients.
    bootstrap_url: String,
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
    let ms = 100 * (attempt as u64 + 1);
    Duration::from_millis(ms.min(2000))
}

pub(crate) fn retry_deadline(timeout: Duration) -> std::time::Instant {
    let timeout = if timeout.is_zero() {
        Duration::from_secs(45)
    } else {
        timeout
    };
    std::time::Instant::now() + timeout
}

pub(crate) fn retry_pending(deadline: std::time::Instant) -> bool {
    std::time::Instant::now() < deadline
}

impl Shared {
    /// One request/response on the current TCP session (no reconnect).
    ///
    /// Steps:
    /// 1. Allocate `request_id` and register a oneshot waiter.
    /// 2. Encode and write the frame under the writer lock.
    /// 3. Wait up to `request_timeout` for the matching response; on timeout drop the waiter.
    async fn round_trip_once(&self, type_: &str, body: Value, payload: &[u8]) -> Result<Frame> {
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

    /// Remember a live producer so reconnect can re-open the same `producerId`.
    pub(crate) async fn remember_producer(&self, id: u64, live: LiveProducer) {
        self.live_producers.lock().await.insert(id, live);
    }

    /// Drop a live producer after CloseProducer.
    pub(crate) async fn forget_producer(&self, id: u64) {
        self.live_producers.lock().await.remove(&id);
    }

    /// Remember a live consumer so reconnect can re-Subscribe the same `consumerId`.
    pub(crate) async fn remember_consumer(&self, id: u64, live: LiveConsumer) {
        self.live_consumers.lock().await.insert(id, live);
    }

    /// Drop a live consumer after CloseConsumer.
    pub(crate) async fn forget_consumer(&self, id: u64) {
        self.live_consumers.lock().await.remove(&id);
    }

    /// Add Flow permits to the remembered consumer so restore can re-issue them.
    ///
    /// Steps: ignore non-positive permits; otherwise add to `last_flow` for `id`.
    pub(crate) async fn note_flow(&self, id: u64, permits: i32) {
        if permits <= 0 {
            return;
        }
        if let Some(reg) = self.live_consumers.lock().await.get_mut(&id) {
            reg.last_flow = reg.last_flow.saturating_add(permits);
        }
    }

    /// Keep the existing Message inbox for `consumer_id`, or allocate one if missing.
    ///
    /// Steps: if a sender is already registered, leave it so the TopicReader keeps its receiver;
    /// otherwise insert a new bounded channel (the TopicReader still holds the original receiver).
    pub(crate) async fn ensure_consumer_inbox(&self, consumer_id: u64) {
        let mut map = self.consumers.lock().await;
        if map.contains_key(&consumer_id) {
            return;
        }
        let (tx, _rx) = mpsc::channel(CONSUMER_INBOX_SIZE);
        map.insert(consumer_id, tx);
    }
}

/// Arc-backed session ops (reconnect needs to spawn `read_loop` with `Arc<Shared>`).
pub(crate) trait SharedExt {
    async fn round_trip(
        self: &Arc<Self>,
        type_: &str,
        body: Value,
        payload: &[u8],
    ) -> Result<Frame>;
    async fn lookup(self: &Arc<Self>, topic: &str) -> Result<String>;
    async fn open_producer(
        self: &Arc<Self>,
        topic: &str,
        name: &str,
        idempotent: bool,
        producer_id: u64,
        require_existing: bool,
    ) -> Result<u64>;
    async fn reconnect_arc(self: &Arc<Self>, addr: &str) -> Result<()>;
    async fn migrate_on_not_owner(self: &Arc<Self>, topic: &str, code: &str) -> Result<()>;
    async fn ensure_session(self: &Arc<Self>) -> Result<()>;
    async fn reconnect_and_restore(self: &Arc<Self>) -> Result<()>;
    async fn close_producer_wire(self: &Arc<Self>, id: u64) -> Result<()>;
    async fn close_consumer_wire(self: &Arc<Self>, id: u64) -> Result<()>;
}

impl SharedExt for Shared {
    /// Request/response round-trip, restoring the Proxy session when the TCP socket is dead.
    ///
    /// Steps:
    /// 1. [`Self::ensure_session`] so a dropped connection is re-dialed and live ids restored.
    /// 2. [`Shared::round_trip_once`].
    /// 3. On I/O failure, mark the session dead and retry once unless a restore is already running.
    async fn round_trip(
        self: &Arc<Self>,
        type_: &str,
        body: Value,
        payload: &[u8],
    ) -> Result<Frame> {
        self.ensure_session().await?;
        match self.round_trip_once(type_, body.clone(), payload).await {
            Ok(fr) => Ok(fr),
            Err(e) if self.restoring.load(Ordering::Relaxed) => Err(e),
            Err(_) => {
                self.conn_dead.store(true, Ordering::Relaxed);
                self.ensure_session().await?;
                self.round_trip_once(type_, body, payload).await
            }
        }
    }

    /// Resolve topic Owner `brokerUrl` via Lookup.
    ///
    /// Steps: send Lookup → parse `brokerUrl` from body → normalize with [`dial_addr`].
    async fn lookup(self: &Arc<Self>, topic: &str) -> Result<String> {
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
        self: &Arc<Self>,
        topic: &str,
        name: &str,
        idempotent: bool,
        producer_id: u64,
        require_existing: bool,
    ) -> Result<u64> {
        let mut body = json!({
            fields::TOPIC: topic,
            fields::PRODUCER_NAME: name,
            fields::ENABLE_IDEMPOTENCY: idempotent,
            fields::PRODUCER_ID: producer_id,
        });
        if require_existing {
            body[fields::REQUIRE_EXISTING] = json!(true);
        }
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

        let handle = spawn_read_loop(reader, Arc::clone(self));
        *self.read_task.lock().await = Some(handle);

        let body = json!({
            fields::PROTOCOL_VERSION: 1,
            fields::CLIENT_VERSION: CLIENT_VERSION,
            fields::AUTH_TOKEN: self.auth_token,
        });
        self.conn_dead.store(false, Ordering::Relaxed);
        let fr = match self.round_trip_once(types::CONNECT, body, &[]).await {
            Ok(fr) => fr,
            Err(e) => {
                self.conn_dead.store(true, Ordering::Relaxed);
                return Err(e);
            }
        };
        if fr.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            self.conn_dead.store(true, Ordering::Relaxed);
            return Err(Error::AuthFailed);
        }
        Ok(())
    }

    /// On `NotOwner`, reconnect to the original Proxy and restore live producers/consumers.
    ///
    /// Steps:
    /// 1. No-op unless `code` is NotOwner.
    /// 2. Mark the session dead and [`Self::reconnect_and_restore`].
    async fn migrate_on_not_owner(self: &Arc<Self>, _topic: &str, code: &str) -> Result<()> {
        if code != err::NOT_OWNER {
            return Ok(());
        }
        self.conn_dead.store(true, Ordering::Relaxed);
        self.reconnect_and_restore().await
    }

    /// Reconnect to the original Proxy and restore producers/consumers when the session is dead.
    ///
    /// Steps: no-op while a restore is in flight or the session is live; otherwise [`Self::reconnect_and_restore`].
    async fn ensure_session(self: &Arc<Self>) -> Result<()> {
        if self.restoring.load(Ordering::Relaxed) || !self.conn_dead.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.reconnect_and_restore().await
    }

    /// Dial the original Proxy URL, Connect, then re-open every live producer and consumer.
    ///
    /// Steps:
    /// 1. Serialize reconnect so concurrent Send/Subscribe retries share one restore.
    /// 2. Dial `bootstrap_url` and Connect on the new socket.
    /// 3. Re-register each live producer with its original producerId.
    /// 4. Re-subscribe each live consumer with its original consumerId and re-issue accumulated Flow.
    ///
    /// On restore failure the session is marked dead so the next call retries.
    async fn reconnect_and_restore(self: &Arc<Self>) -> Result<()> {
        let _guard = self.reconnect_lock.lock().await;
        if !self.conn_dead.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.reconnect_arc(&self.bootstrap_url).await?;
        self.restoring.store(true, Ordering::Relaxed);
        let restored = self.restore_session().await;
        self.restoring.store(false, Ordering::Relaxed);
        if restored.is_err() {
            self.conn_dead.store(true, Ordering::Relaxed);
        }
        restored
    }

    /// Send CloseProducer for `id` and drop the live registration.
    ///
    /// Steps: round-trip CloseProducer → forget the producer id. Missing ids are still forgotten.
    async fn close_producer_wire(self: &Arc<Self>, id: u64) -> Result<()> {
        let body = json!({ fields::PRODUCER_ID: id });
        let result = self.round_trip(types::CLOSE_PRODUCER, body, &[]).await;
        self.forget_producer(id).await;
        let fr = result?;
        if fr.header.type_ != types::CLOSE_PRODUCER_SUCCESS
            && fr.header.broker_err.as_deref().unwrap_or("").is_empty()
        {
            return Err(Error::Protocol(format!(
                "close producer: unexpected {}",
                fr.header.type_
            )));
        }
        Ok(())
    }

    /// Send CloseConsumer for `id`, drop the live registration, and unregister the inbox.
    ///
    /// Steps: round-trip CloseConsumer → forget the consumer id → drop the Message queue.
    async fn close_consumer_wire(self: &Arc<Self>, id: u64) -> Result<()> {
        let body = json!({ fields::CONSUMER_ID: id });
        let result = self.round_trip(types::CLOSE_CONSUMER, body, &[]).await;
        self.forget_consumer(id).await;
        self.unregister_consumer(id).await;
        let fr = result?;
        if fr.header.type_ != types::CLOSE_CONSUMER_SUCCESS
            && fr.header.broker_err.as_deref().unwrap_or("").is_empty()
        {
            return Err(Error::Protocol(format!(
                "close consumer: unexpected {}",
                fr.header.type_
            )));
        }
        Ok(())
    }
}

impl Shared {
    /// Restore the Proxy session after the read loop marks it dead.
    ///
    /// Steps:
    /// 1. Exit when the session is live again.
    /// 2. Call [`SharedExt::reconnect_and_restore`]; on failure sleep with backoff and retry until restore succeeds.
    ///
    /// Background restore continues for the Client lifetime so a consume-only Receive can resume after a rolling restart. User-facing Send/Subscribe/Ack still bound retries with `retry_timeout`.
    async fn recover_loop(self: Arc<Self>) {
        let mut attempt = 0usize;
        loop {
            if !self.conn_dead.load(Ordering::Relaxed) {
                return;
            }
            if self.reconnect_and_restore().await.is_ok() {
                return;
            }
            tokio::time::sleep(backoff(attempt)).await;
            attempt = attempt.saturating_add(1);
        }
    }

    /// Re-open remembered producers and consumers on the current connection.
    ///
    /// Steps:
    /// 1. Snapshot live producer/consumer maps.
    /// 2. Producer each snapshot with the original producerId (`round_trip_once`, no nested restore).
    /// 3. Keep each consumer inbox, Subscribe with the original consumerId, then Flow `last_flow`.
    async fn restore_session(self: &Arc<Self>) -> Result<()> {
        let producers: Vec<(u64, LiveProducer)> = self
            .live_producers
            .lock()
            .await
            .iter()
            .map(|(id, live)| (*id, live.clone()))
            .collect();
        let consumers: Vec<(u64, LiveConsumer)> = self
            .live_consumers
            .lock()
            .await
            .iter()
            .map(|(id, live)| (*id, live.clone()))
            .collect();

        for (id, p) in producers {
            let body = json!({
                fields::TOPIC: p.topic,
                fields::PRODUCER_NAME: p.name,
                fields::ENABLE_IDEMPOTENCY: p.idempotent,
                fields::PRODUCER_ID: id,
                fields::REQUIRE_EXISTING: p.require_existing,
            });
            let fr = self.round_trip_once(types::PRODUCER, body, &[]).await?;
            if let Some(code) = fr.header.broker_err.as_deref() {
                if code != err::OK && !code.is_empty() {
                    return Err(Error::Protocol(format!("restore producer: {code}")));
                }
            }
        }
        for (id, co) in consumers {
            self.ensure_consumer_inbox(id).await;
            let body = json!({
                fields::TOPIC: co.topic,
                fields::SUBSCRIPTION: co.sub,
                fields::MODE: co.mode,
                fields::INITIAL_POSITION: INITIAL_EARLIEST,
                fields::CONSUMER_ID: id,
            });
            let fr = self.round_trip_once(types::SUBSCRIBE, body, &[]).await?;
            if let Some(code) = fr.header.broker_err.as_deref() {
                if code != err::OK && !code.is_empty() {
                    return Err(Error::Protocol(format!("restore consumer: {code}")));
                }
            }
            if co.last_flow > 0 {
                let req_id = self.req.fetch_add(1, Ordering::Relaxed) + 1;
                let header = Header {
                    type_: types::FLOW.into(),
                    request_id: req_id,
                    correlation: None,
                    broker_err: None,
                    body: Some(json!({
                        fields::CONSUMER_ID: id,
                        fields::PERMITS: co.last_flow
                    })),
                };
                let mut w = self.writer.lock().await;
                encode_write(&mut *w, &header, &[]).await?;
            }
        }
        Ok(())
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
            retry_timeout: if cfg.retry_timeout.is_zero() {
                Duration::from_secs(45)
            } else {
                cfg.retry_timeout
            },
            disable_batching: cfg.disable_batching,
            batch_linger,
            batch_max_messages,
            batch_max_bytes: cfg.batch_max_bytes,
            bootstrap_url: cfg.service_url.clone(),
            live_producers: Mutex::new(HashMap::new()),
            live_consumers: Mutex::new(HashMap::new()),
            conn_dead: AtomicBool::new(false),
            restoring: AtomicBool::new(false),
            reconnect_lock: Mutex::new(()),
        });
        let handle = spawn_read_loop(reader, Arc::clone(&shared));
        *shared.read_task.lock().await = Some(handle);

        let bootstrap_url = cfg.service_url.clone();
        let client = Self {
            shared,
            bootstrap_url,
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

/// Decode a Message frame into the public [`Message`] shape (id + header + payload).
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
        num_messages: body
            .get(fields::NUM_MESSAGES)
            .and_then(|v| v.as_u64())
            .unwrap_or(1) as u32,
        payload: fr.payload,
        header: header_from_body(&body),
        topic: None,
        partition: None,
        redelivery: body
            .get(fields::REDELIVERY)
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32,
    }
}

/// Parse optional message-header fields from a JSON body object.
pub(crate) fn header_from_body(body: &Value) -> MessageHeader {
    let partition_key = body
        .get(fields::PARTITION_KEY)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let ordering_key = body
        .get(fields::ORDERING_KEY)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let mut properties = BTreeMap::new();
    if let Some(obj) = body.get(fields::PROPERTIES).and_then(|v| v.as_object()) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                properties.insert(k.clone(), s.to_string());
            }
        }
    }
    MessageHeader {
        partition_key,
        ordering_key,
        properties,
    }
}

/// Write non-empty header fields onto a Send / BatchSend item JSON object.
pub(crate) fn write_header_fields(body: &mut Value, header: &MessageHeader) {
    if let Some(k) = header.partition_key.as_deref().filter(|s| !s.is_empty()) {
        body[fields::PARTITION_KEY] = json!(k);
    }
    if let Some(k) = header.ordering_key.as_deref().filter(|s| !s.is_empty()) {
        body[fields::ORDERING_KEY] = json!(k);
    }
    if !header.properties.is_empty() {
        body[fields::PROPERTIES] = json!(header.properties);
    }
}

/// Spawn [`read_loop`] behind a type-erased future so reconnect → read → recover cannot cycle opaque types.
fn spawn_read_loop(reader: ReadHalf<TcpStream>, shared: Arc<Shared>) -> JoinHandle<()> {
    let fut: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(read_loop(reader, shared));
    tokio::spawn(fut)
}

/// Spawn [`Shared::recover_loop`] behind a type-erased future (see [`spawn_read_loop`]).
fn spawn_recover_loop(shared: Arc<Shared>) {
    let fut: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(shared.recover_loop());
    tokio::spawn(fut);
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
            Err(_) => {
                shared.conn_dead.store(true, Ordering::Relaxed);
                spawn_recover_loop(Arc::clone(&shared));
                break;
            }
        }
    }
}

/// Delivered payload with MessageID (`ledgerId`, `entryId`[, `batchIndex`]).
#[derive(Debug, Clone)]
pub struct Message {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub batch_index: Option<u32>,
    /// Unpacked business-message count of the originating ledger entry (`1` for singles).
    pub num_messages: u32,
    pub payload: Vec<u8>,
    /// Persisted message header (empty when the producer sent none).
    pub header: MessageHeader,
    /// Physical topic that delivered this message.
    pub topic: Option<String>,
    /// Shard index within the logical topic (Some(0) when single-shard).
    pub partition: Option<usize>,
    /// Broker redelivery count (0 on first delivery).
    pub redelivery: u32,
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
