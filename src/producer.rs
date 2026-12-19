//! Producer API and per-topic wire writer.

use crate::router::{MessageRouter, MessageRoutingMode}; // MessageRouter kept for ProducerOptions API
use crate::wire::{batch_send_parts, err, fields, retryable, types};
use crate::{
    backoff, retry_deadline, retry_pending, write_header_fields, Client, Error, LiveProducer,
    MessageHeader, MessageId, Result, Shared, SharedExt,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Mutex};

/// Options for [`Client::create_producer`] (API compat; Proxy owns partition routing).
#[derive(Default)]
pub struct ProducerOptions {
    pub routing_mode: MessageRoutingMode,
    pub num_partitions: Option<usize>,
    pub custom_router: Option<Arc<dyn MessageRouter>>,
}

/// Publishes to a logical topic over a single Proxy session (design/14).
pub struct Producer {
    pub(crate) writers: Vec<TopicWriter>,
    pub(crate) _clients: Vec<Client>,
}

impl Client {
    /// Open a wire producer on one physical topic name.
    pub(crate) async fn create_topic_writer(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
    ) -> Result<TopicWriter> {
        self.create_topic_writer_existing(topic, name, idempotent, false)
            .await
    }

    /// Open a Producer; when `require_existing` is true a missing topic returns TopicNotFound.
    pub(crate) async fn create_topic_writer_existing(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
        require_existing: bool,
    ) -> Result<TopicWriter> {
        let pid = self.shared.producer_id_gen.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        let deadline = retry_deadline(self.shared.retry_timeout);
        let mut i = 0usize;
        while retry_pending(deadline) {
            let attempt = i;
            i += 1;
            match self
                .shared
                .open_producer(topic, name, idempotent, pid, require_existing)
                .await
            {
                Ok(echo) => {
                    self.shared
                        .remember_producer(
                            echo,
                            LiveProducer {
                                topic: topic.into(),
                                name: name.into(),
                                idempotent,
                                require_existing,
                            },
                        )
                        .await;
                    return Ok(TopicWriter {
                        inner: Arc::new(TopicWriterInner {
                            client: Arc::clone(&self.shared),
                            topic: topic.into(),
                            name: name.into(),
                            producer_id: AtomicU64::new(echo),
                            idempotent,
                            require_existing,
                            seq: AtomicU64::new(0),
                            batch: Mutex::new(BatchState::default()),
                        }),
                    });
                }
                Err(Error::Protocol(code)) if retryable(&code) => {
                    let _ = self.shared.migrate_on_not_owner(topic, &code).await;
                    last = Some(Error::Protocol(code));
                    tokio::time::sleep(backoff(attempt)).await;
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(attempt)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("producer failed".into())))
    }

    /// Create a producer on a logical topic via Proxy (design/14).
    ///
    /// Steps: open one wire Producer on the logical name; Proxy fans out to physical partitions.
    pub async fn create_producer(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
        opts: ProducerOptions,
    ) -> Result<Producer> {
        let _ = opts;
        let w = self.create_topic_writer(topic, name, idempotent).await?;
        Ok(Producer {
            writers: vec![w],
            _clients: Vec::new(),
        })
    }
}

impl Producer {
    /// Client session reports 1; physical N is owned by Proxy.
    pub fn num_partitions(&self) -> usize {
        if self.writers.is_empty() {
            0
        } else {
            1
        }
    }

    pub async fn send(&self, payload: &[u8]) -> Result<MessageId> {
        self.send_with_key(None, payload).await
    }

    pub async fn send_with_key(&self, key: Option<&[u8]>, payload: &[u8]) -> Result<MessageId> {
        if self.writers.is_empty() {
            return Err(Error::Protocol("producer closed".into()));
        }
        let key_s = key.and_then(|k| std::str::from_utf8(k).ok());
        self.writers[0].send_keyed(key_s, payload).await
    }

    /// Publish `payload` with a durable [`MessageHeader`].
    ///
    /// Steps: keyed messages skip local batching; otherwise the header rides each BatchSend item.
    /// The Broker persists the header and consume / redelivery / DLQ return it unchanged.
    pub async fn send_with_header(
        &self,
        header: MessageHeader,
        payload: &[u8],
    ) -> Result<MessageId> {
        if self.writers.is_empty() {
            return Err(Error::Protocol("producer closed".into()));
        }
        self.writers[0].send_with_header(header, payload).await
    }

    pub async fn flush(&self) {
        for w in &self.writers {
            w.flush().await;
        }
    }

    /// Flush linger buffers, send CloseProducer, and drop local writers.
    ///
    /// Steps: flush each writer → CloseProducer on the Client session → clear writers.
    /// The Client TCP stays open for other producers/consumers.
    pub async fn close(&mut self) {
        self.flush().await;
        for w in self.writers.drain(..) {
            let id = w.inner.producer_id.load(Ordering::Relaxed);
            let _ = w.inner.client.close_producer_wire(id).await;
        }
    }
}

struct BatchItem {
    seq: u64,
    header: MessageHeader,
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

struct TopicWriterInner {
    client: Arc<Shared>,
    topic: String,
    name: String,
    producer_id: AtomicU64,
    idempotent: bool,
    require_existing: bool,
    seq: AtomicU64,
    batch: Mutex<BatchState>,
}

/// Wire producer bound to one physical topic name.
#[derive(Clone)]
pub(crate) struct TopicWriter {
    inner: Arc<TopicWriterInner>,
}

impl TopicWriter {
    fn batching(&self) -> bool {
        !self.inner.client.disable_batching
    }

    /// Send one message without a routing key.
    pub async fn send(&self, payload: &[u8]) -> Result<MessageId> {
        self.send_keyed(None, payload).await
    }

    /// Send with optional `partitionKey` (Proxy routes; keyed skips local batching).
    pub async fn send_keyed(&self, key: Option<&str>, payload: &[u8]) -> Result<MessageId> {
        let header = MessageHeader {
            partition_key: key.filter(|k| !k.is_empty()).map(|s| s.to_string()),
            ..Default::default()
        };
        self.send_with_header(header, payload).await
    }

    /// Send with a durable message header. Non-empty `partitionKey` skips local batching.
    pub async fn send_with_header(
        &self,
        header: MessageHeader,
        payload: &[u8],
    ) -> Result<MessageId> {
        let keyed = header
            .partition_key
            .as_deref()
            .map(|k| !k.is_empty())
            .unwrap_or(false);
        if keyed || !self.batching() {
            return self.send_one(&header, payload).await;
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
                header,
                payload: payload.to_vec(),
                tx,
            });
            st.bytes += payload.len();
            flush_now = st.buf.len() >= max_msgs || (max_bytes > 0 && st.bytes >= max_bytes);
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

    async fn batch_send_round_trip(&self, items: &[BatchItem]) -> Result<Vec<(u64, MessageId)>> {
        let mut last = None;
        let deadline = retry_deadline(self.inner.client.retry_timeout);
        let mut i = 0usize;
        while retry_pending(deadline) {
            let attempt = i;
            i += 1;
            let producer_id = self.inner.producer_id.load(Ordering::Relaxed);
            let messages: Vec<Value> = items
                .iter()
                .map(|it| {
                    let mut m = json!({
                        fields::SEQUENCE_ID: it.seq,
                        fields::PAYLOAD_LEN: it.payload.len() as u32,
                    });
                    write_header_fields(&mut m, &it.header);
                    m
                })
                .collect();
            let mut concat = Vec::new();
            for it in items {
                concat.extend_from_slice(&it.payload);
            }
            let (body, payload) = batch_send_parts(0, producer_id, messages, concat);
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
                        let code = b.get(fields::CODE).and_then(|v| v.as_str()).unwrap_or("");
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
                                        self.inner.require_existing,
                                    )
                                    .await
                                {
                                    self.inner.producer_id.store(echo, Ordering::Relaxed);
                                }
                            }
                            last = Some(Error::Protocol(retry_code.into()));
                            tokio::time::sleep(backoff(attempt)).await;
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
                                    self.inner.require_existing,
                                )
                                .await
                            {
                                self.inner.producer_id.store(echo, Ordering::Relaxed);
                            }
                        }
                        last = Some(Error::Protocol(retry_code.into()));
                        tokio::time::sleep(backoff(attempt)).await;
                        continue;
                    }
                    return Err(Error::Protocol(format!("batch send: {code}")));
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(attempt)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("batch send failed".into())))
    }

    async fn send_one(&self, header: &MessageHeader, payload: &[u8]) -> Result<MessageId> {
        let sequence_id = self.inner.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        let deadline = retry_deadline(self.inner.client.retry_timeout);
        let mut i = 0usize;
        while retry_pending(deadline) {
            let attempt = i;
            i += 1;
            let producer_id = self.inner.producer_id.load(Ordering::Relaxed);
            let mut body = json!({
                fields::PRODUCER_ID: producer_id,
                fields::SEQUENCE_ID: sequence_id,
            });
            write_header_fields(&mut body, header);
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
                                    self.inner.require_existing,
                                )
                                .await
                            {
                                self.inner.producer_id.store(echo, Ordering::Relaxed);
                            }
                        }
                        last = Some(Error::Protocol(retry_code.into()));
                        tokio::time::sleep(backoff(attempt)).await;
                        continue;
                    }
                    return Err(Error::Protocol(format!("send: {code}")));
                }
                Err(Error::Timeout) => {
                    last = Some(Error::Timeout);
                    tokio::time::sleep(backoff(attempt)).await;
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(attempt)).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("send failed".into())))
    }
}
