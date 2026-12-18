//! open-message Rust client (OM framing over TCP).
//!
//! Retries `NotOwner` / `Fenced` / `Timeout` / `Unavailable` / `QuotaExceeded` with
//! Lookup → reconnect (parity with open-message-client-go). Prefer Proxy `service_url`.

mod wire;

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex, oneshot};
use tokio::task::JoinHandle;
use wire::{
    decode_read, encode_write, err, fields, retryable, types, Frame, Header,
};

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
const MODE_EXCLUSIVE: &str = "Exclusive";
const INITIAL_EARLIEST: &str = "Earliest";

#[derive(Clone, Debug)]
pub struct Config {
    /// Proxy (prod) or Broker (dev). Prefer absolute `om://host:port`.
    pub service_url: String,
    pub auth_token: String,
    pub max_retries: usize,
    pub dial_timeout: Duration,
    pub request_timeout: Duration,
    /// When >0, coalesce Sends into BatchSend (N messages → one ledger entry).
    pub batch_linger: Duration,
    /// Max messages per BatchSend (default 32 when batching).
    pub batch_max_messages: usize,
    /// Max total payload bytes per BatchSend (`0` = unlimited).
    pub batch_max_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            service_url: "127.0.0.1:6650".into(),
            auth_token: String::new(),
            max_retries: 8,
            dial_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            batch_linger: Duration::ZERO,
            batch_max_messages: 0,
            batch_max_bytes: 0,
        }
    }
}

impl Config {
    fn batching(&self) -> bool {
        self.batch_linger > Duration::ZERO || self.batch_max_messages > 1
    }

    fn batch_max_messages_effective(&self) -> usize {
        if self.batch_max_messages == 0 {
            32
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
    inbox_tx: mpsc::Sender<Frame>,
    req: AtomicU64,
    /// Pulsar-style: client-generated ids, unique within this client process / connection usage.
    producer_id_gen: AtomicU64,
    consumer_id_gen: AtomicU64,
    service_url: Mutex<String>,
    auth_token: String,
    max_retries: usize,
    dial_timeout: Duration,
    request_timeout: Duration,
    batch_linger: Duration,
    batch_max_messages: usize,
    batch_max_bytes: usize,
}

pub struct Client {
    shared: Arc<Shared>,
    inbox_rx: Mutex<mpsc::Receiver<Frame>>,
}

/// Normalize `service_url` / Lookup brokerUrl to a TCP dial target (`host:port`).
///
/// Prefer absolute `om://host:port`; also accepts bare `host:port` or `tcp://host:port`.
fn dial_addr(raw: &str) -> String {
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
trait SharedExt {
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
        if cfg.service_url.is_empty() {
            return Err(Error::Protocol(
                "service_url required (Proxy host:port)".into(),
            ));
        }
        let stream =
            tokio::time::timeout(cfg.dial_timeout, TcpStream::connect(&cfg.service_url))
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(Error::Io)?;
        let (reader, writer) = tokio::io::split(stream);
        let (inbox_tx, inbox_rx) = mpsc::channel(256);
        let batch_max_messages = if cfg.batching() {
            cfg.batch_max_messages_effective()
        } else {
            0
        };
        let shared = Arc::new(Shared {
            writer: Mutex::new(writer),
            read_task: Mutex::new(None),
            wait: Mutex::new(HashMap::new()),
            inbox_tx,
            req: AtomicU64::new(0),
            producer_id_gen: AtomicU64::new(0),
            consumer_id_gen: AtomicU64::new(0),
            service_url: Mutex::new(cfg.service_url.clone()),
            auth_token: cfg.auth_token,
            max_retries: cfg.max_retries,
            dial_timeout: cfg.dial_timeout,
            request_timeout: cfg.request_timeout,
            batch_linger: cfg.batch_linger,
            batch_max_messages,
            batch_max_bytes: cfg.batch_max_bytes,
        });
        let handle = tokio::spawn(read_loop(reader, Arc::clone(&shared)));
        *shared.read_task.lock().await = Some(handle);

        let client = Self {
            shared,
            inbox_rx: Mutex::new(inbox_rx),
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

    /// Create a producer with retries; on NotOwner Lookup → reconnect.
    ///
    /// Steps (per attempt): Producer frame → on retryable migrate if NotOwner → backoff → retry.
    pub async fn create_producer(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
    ) -> Result<Producer> {
        let pid = self.shared.producer_id_gen.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        for i in 0..self.shared.max_retries {
            match self
                .shared
                .open_producer(topic, name, idempotent, pid)
                .await
            {
                Ok(echo) => {
                    return Ok(Producer {
                        inner: Arc::new(ProducerInner {
                            client: Arc::clone(&self.shared),
                            topic: topic.into(),
                            name: name.into(),
                            producer_id: AtomicU64::new(echo),
                            idempotent,
                            seq: AtomicU64::new(0),
                            batch: Mutex::new(BatchState::default()),
                        }),
                    });
                }
                Err(Error::Protocol(code)) if retryable(&code) => {
                    let _ = self.shared.migrate_on_not_owner(topic, &code).await;
                    last = Some(Error::Protocol(code));
                    tokio::time::sleep(backoff(i)).await;
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(i)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("producer failed".into())))
    }

    /// Subscribe with retries; on NotOwner Lookup → reconnect.
    ///
    /// Steps (per attempt): Subscribe → retryable migrate if NotOwner → backoff → retry.
    pub async fn subscribe(&self, topic: &str, sub: &str, mode: &str) -> Result<Consumer> {
        let mode = if mode.is_empty() { MODE_EXCLUSIVE } else { mode };
        let cid = self.shared.consumer_id_gen.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        for i in 0..self.shared.max_retries {
            let body = json!({
                fields::TOPIC: topic,
                fields::SUBSCRIPTION: sub,
                fields::MODE: mode,
                fields::INITIAL_POSITION: INITIAL_EARLIEST,
                fields::CONSUMER_ID: cid,
            });
            match self.shared.round_trip(types::SUBSCRIBE, body, &[]).await {
                Ok(fr) => {
                    if let Some(code) = fr.header.broker_err.as_deref() {
                        if code != err::OK && !code.is_empty() {
                            if retryable(code) {
                                let _ = self.shared.migrate_on_not_owner(topic, code).await;
                                last = Some(Error::Protocol(format!("subscribe: {code}")));
                                tokio::time::sleep(backoff(i)).await;
                                continue;
                            }
                            return Err(Error::Protocol(format!("subscribe: {code}")));
                        }
                    }
                    let echo = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get(fields::CONSUMER_ID))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(cid);
                    return Ok(Consumer {
                        shared: Arc::clone(&self.shared),
                        consumer_id: echo,
                    });
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(i)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("subscribe failed".into())))
    }

    /// Receive next pushed Message frame (shared connection inbox).
    pub async fn receive(&self) -> Result<Message> {
        let mut rx = self.inbox_rx.lock().await;
        let fr = rx
            .recv()
            .await
            .ok_or_else(|| Error::Protocol("inbox closed".into()))?;
        let body = fr.header.body.unwrap_or(Value::Null);
        let batch_index = body
            .get(fields::BATCH_INDEX)
            .and_then(|v| v.as_u64())
            .map(|v| v as u32);
        Ok(Message {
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
        })
    }
}

async fn read_loop(mut reader: ReadHalf<TcpStream>, shared: Arc<Shared>) {
    loop {
        match decode_read(&mut reader).await {
            Ok(fr) => {
                if fr.header.type_ == types::MESSAGE {
                    let _ = shared.inbox_tx.send(fr).await;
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

struct BatchItem {
    seq: u64,
    payload: Vec<u8>,
    tx: oneshot::Sender<Result<MessageId>>,
}

#[derive(Default)]
struct BatchState {
    buf: Vec<BatchItem>,
    bytes: usize,
    flushing: bool,
    linger_armed: bool,
}

struct ProducerInner {
    client: Arc<Shared>,
    topic: String,
    name: String,
    producer_id: AtomicU64,
    idempotent: bool,
    seq: AtomicU64,
    batch: Mutex<BatchState>,
}

/// Producer handle (cloneable) with optional BatchSend linger.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<ProducerInner>,
}

impl Producer {
    fn batching(&self) -> bool {
        self.inner.client.batch_linger > Duration::ZERO
            || self.inner.client.batch_max_messages > 1
    }

    /// Send one message. With batch linger / max messages, coalesces into BatchSend
    /// (one ledger entry) and returns [`MessageId`] with `batch_index`.
    pub async fn send(&self, payload: &[u8]) -> Result<MessageId> {
        if !self.batching() {
            return self.send_one(payload).await;
        }
        let (tx, rx) = oneshot::channel();
        let seq = self.inner.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let max_msgs = self.inner.client.batch_max_messages.max(1);
        let max_bytes = self.inner.client.batch_max_bytes;
        let linger = self.inner.client.batch_linger;
        let mut start_linger = false;
        let flush_now;
        {
            let mut st = self.inner.batch.lock().await;
            st.buf.push(BatchItem {
                seq,
                payload: payload.to_vec(),
                tx,
            });
            st.bytes += payload.len();
            flush_now = st.buf.len() >= max_msgs
                || (max_bytes > 0 && st.bytes >= max_bytes);
            if !flush_now && linger > Duration::ZERO && !st.linger_armed && !st.flushing {
                st.linger_armed = true;
                start_linger = true;
            }
        }
        if flush_now {
            self.clone().flush().await;
        } else if start_linger {
            let p = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(p.inner.client.batch_linger).await;
                p.flush().await;
            });
        }
        match rx.await {
            Ok(r) => r,
            Err(_) => Err(Error::Protocol("batch waiter dropped".into())),
        }
    }

    /// Flush linger buffer (BatchSend). No-op when batching is off.
    ///
    /// Steps: take the current buffer → BatchSend round-trip → complete waiters →
    /// repeat while more messages were queued during the in-flight flush.
    pub async fn flush(&self) {
        if !self.batching() {
            return;
        }
        loop {
            let items = {
                let mut st = self.inner.batch.lock().await;
                st.linger_armed = false;
                if st.buf.is_empty() || st.flushing {
                    return;
                }
                st.flushing = true;
                st.bytes = 0;
                std::mem::take(&mut st.buf)
            };
            let result = self.batch_send_round_trip(&items).await;
            {
                let mut st = self.inner.batch.lock().await;
                st.flushing = false;
            }
            match result {
                Ok(results) => {
                    let mut by_seq = HashMap::new();
                    for r in results {
                        by_seq.insert(r.0, r.1);
                    }
                    for (i, it) in items.into_iter().enumerate() {
                        let id = by_seq.get(&it.seq).copied().unwrap_or(MessageId {
                            ledger_id: 0,
                            entry_id: 0,
                            batch_index: i as u32,
                        });
                        let _ = it.tx.send(Ok(id));
                    }
                }
                Err(e) => {
                    for it in items {
                        let _ = it.tx.send(Err(Error::Protocol(e.to_string())));
                    }
                }
            }
            let pending = {
                let st = self.inner.batch.lock().await;
                !st.buf.is_empty()
            };
            if !pending {
                return;
            }
        }
    }

    async fn batch_send_round_trip(
        &self,
        items: &[BatchItem],
    ) -> Result<Vec<(u64, MessageId)>> {
        let mut last = None;
        for i in 0..self.inner.client.max_retries {
            let producer_id = self.inner.producer_id.load(Ordering::Relaxed);
            let messages: Vec<Value> = items
                .iter()
                .map(|it| {
                    json!({
                        fields::SEQUENCE_ID: it.seq,
                        fields::PAYLOAD_LEN: it.payload.len() as u32,
                    })
                })
                .collect();
            let mut payload = Vec::new();
            for it in items {
                payload.extend_from_slice(&it.payload);
            }
            let body = json!({
                fields::PRODUCER_ID: producer_id,
                fields::MESSAGES: messages,
            });
            match self
                .inner
                .client
                .round_trip(types::BATCH_SEND, body, &payload)
                .await
            {
                Ok(fr)
                    if fr.header.type_ == types::BATCH_SEND_RECEIPT
                        || fr.header.type_ == types::BATCH_SEND_ERROR =>
                {
                    let b = fr.header.body.unwrap_or(Value::Null);
                    if fr.header.type_ == types::BATCH_SEND_ERROR {
                        let code = b
                            .get(fields::CODE)
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let broker = fr.header.broker_err.as_deref().unwrap_or("");
                        let retry_code = if retryable(code) {
                            code
                        } else if retryable(broker) {
                            broker
                        } else {
                            ""
                        };
                        if !retry_code.is_empty() {
                            if retry_code == err::NOT_OWNER {
                                let _ = self
                                    .inner
                                    .client
                                    .migrate_on_not_owner(&self.inner.topic, err::NOT_OWNER)
                                    .await;
                                let pid = self.inner.producer_id.load(Ordering::Relaxed);
                                if let Ok(echo) = self
                                    .inner
                                    .client
                                    .open_producer(
                                        &self.inner.topic,
                                        &self.inner.name,
                                        self.inner.idempotent,
                                        pid,
                                    )
                                    .await
                                {
                                    self.inner.producer_id.store(echo, Ordering::Relaxed);
                                }
                            }
                            last = Some(Error::Protocol(retry_code.into()));
                            tokio::time::sleep(backoff(i)).await;
                            continue;
                        }
                        return Err(Error::Protocol(format!("batch send: {code}")));
                    }
                    let arr = b
                        .get(fields::RESULTS)
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    let mut out = Vec::with_capacity(arr.len());
                    for el in arr {
                        let seq = el
                            .get(fields::SEQUENCE_ID)
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0);
                        let id = MessageId {
                            ledger_id: el
                                .get(fields::LEDGER_ID)
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0),
                            entry_id: el
                                .get(fields::ENTRY_ID)
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0),
                            batch_index: el
                                .get(fields::BATCH_INDEX)
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0) as u32,
                        };
                        out.push((seq, id));
                    }
                    return Ok(out);
                }
                Ok(fr) => {
                    let code = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get(fields::CODE))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let broker = fr.header.broker_err.as_deref().unwrap_or("");
                    let retry_code = if retryable(code) {
                        code
                    } else if retryable(broker) {
                        broker
                    } else {
                        ""
                    };
                    if !retry_code.is_empty() {
                        if retry_code == err::NOT_OWNER {
                            let _ = self
                                .inner
                                .client
                                .migrate_on_not_owner(&self.inner.topic, err::NOT_OWNER)
                                .await;
                            let pid = self.inner.producer_id.load(Ordering::Relaxed);
                            if let Ok(echo) = self
                                .inner
                                .client
                                .open_producer(
                                    &self.inner.topic,
                                    &self.inner.name,
                                    self.inner.idempotent,
                                    pid,
                                )
                                .await
                            {
                                self.inner.producer_id.store(echo, Ordering::Relaxed);
                            }
                        }
                        last = Some(Error::Protocol(retry_code.into()));
                        tokio::time::sleep(backoff(i)).await;
                        continue;
                    }
                    return Err(Error::Protocol(format!("batch send: {code}")));
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(i)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("batch send failed".into())))
    }

    async fn send_one(&self, payload: &[u8]) -> Result<MessageId> {
        let sequence_id = self.inner.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        for i in 0..self.inner.client.max_retries {
            let producer_id = self.inner.producer_id.load(Ordering::Relaxed);
            let body = json!({
                fields::PRODUCER_ID: producer_id,
                fields::SEQUENCE_ID: sequence_id,
            });
            match self
                .inner
                .client
                .round_trip(types::SEND, body, payload)
                .await
            {
                Ok(fr) if fr.header.type_ == types::SEND_RECEIPT => {
                    let b = fr.header.body.unwrap_or(Value::Null);
                    return Ok(MessageId {
                        ledger_id: b
                            .get(fields::LEDGER_ID)
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0),
                        entry_id: b
                            .get(fields::ENTRY_ID)
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0),
                        batch_index: 0,
                    });
                }
                Ok(fr) => {
                    let code = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get(fields::CODE))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let broker = fr.header.broker_err.as_deref().unwrap_or("");
                    let retry_code = if retryable(code) {
                        code
                    } else if retryable(broker) {
                        broker
                    } else {
                        ""
                    };
                    if !retry_code.is_empty() {
                        if retry_code == err::NOT_OWNER {
                            let _ = self
                                .inner
                                .client
                                .migrate_on_not_owner(&self.inner.topic, err::NOT_OWNER)
                                .await;
                            let pid = self.inner.producer_id.load(Ordering::Relaxed);
                            if let Ok(echo) = self
                                .inner
                                .client
                                .open_producer(
                                    &self.inner.topic,
                                    &self.inner.name,
                                    self.inner.idempotent,
                                    pid,
                                )
                                .await
                            {
                                self.inner.producer_id.store(echo, Ordering::Relaxed);
                            }
                        }
                        last = Some(Error::Protocol(retry_code.into()));
                        tokio::time::sleep(backoff(i)).await;
                        continue;
                    }
                    return Err(Error::Protocol(format!("send: {code}")));
                }
                Err(Error::Timeout) => {
                    last = Some(Error::Timeout);
                    tokio::time::sleep(backoff(i)).await;
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(i)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("send failed".into())))
    }
}

pub struct Consumer {
    shared: Arc<Shared>,
    consumer_id: u64,
}

impl Consumer {
    pub async fn flow(&self, permits: i32) -> Result<()> {
        let id = self.shared.req.fetch_add(1, Ordering::Relaxed) + 1;
        let header = Header {
            type_: types::FLOW.into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                fields::CONSUMER_ID: self.consumer_id,
                fields::PERMITS: permits
            })),
        };
        let mut w = self.shared.writer.lock().await;
        encode_write(&mut *w, &header, &[]).await?;
        Ok(())
    }

    pub async fn ack_cumulative(&self, ledger_id: u64, entry_id: i64) -> Result<()> {
        let id = self.shared.req.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = oneshot::channel();
        self.shared.wait.lock().await.insert(id, tx);
        let header = Header {
            type_: types::ACK.into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                fields::CONSUMER_ID: self.consumer_id,
                fields::CUMULATIVE: {
                    fields::LEDGER_ID: ledger_id,
                    fields::ENTRY_ID: entry_id
                }
            })),
        };
        {
            let mut w = self.shared.writer.lock().await;
            encode_write(&mut *w, &header, &[]).await?;
        }
        match tokio::time::timeout(self.shared.request_timeout, rx).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(Error::Protocol("ack channel closed".into())),
            Err(_) => Err(Error::Timeout),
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
