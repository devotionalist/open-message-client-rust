//! Consumer API and per-topic wire reader.

use crate::producer::Producer;
use crate::wire::{
    dlq_props, encode_write, err, fields, retryable, types, Frame, Header, DEFAULT_MAX_REDELIVER_COUNT,
};
use crate::{
    backoff, message_from_frame, retry_deadline, retry_pending, Client, Error, LiveConsumer, Message,
    Result, Shared, SharedExt, INITIAL_EARLIEST, MODE_EXCLUSIVE,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

const MODE_SHARED: &str = "Shared";
const MODE_KEY_SHARED: &str = "Key_Shared";
const MAX_PROPERTY_KEYS: usize = 64;

/// Client-side DLQ policy (off unless [`Client::subscribe_with_dead_letter`] is used).
///
/// `topic` and `subscription` are required. The DLQ topic must already exist.
#[derive(Clone, Debug)]
pub struct DeadLetterPolicy {
    pub topic: String,
    pub subscription: String,
    /// `0` means [`DEFAULT_MAX_REDELIVER_COUNT`]. Overflow when `Message.redelivery` is greater.
    pub max_redeliver_count: u32,
}

impl DeadLetterPolicy {
    fn max_redeliver(&self) -> u32 {
        if self.max_redeliver_count == 0 {
            DEFAULT_MAX_REDELIVER_COUNT
        } else {
            self.max_redeliver_count
        }
    }
}

/// Receives from a logical topic (one wire session per physical shard; merged Receive).
pub struct Consumer {
    readers: Vec<(usize, TopicReader)>,
    _clients: Vec<Client>,
    inbox_rx: mpsc::Receiver<Result<Message>>,
    _joins: Vec<tokio::task::JoinHandle<()>>,
    mode: String,
    dlq: Option<DeadLetterPolicy>,
    dlq_producer: Option<Producer>,
}

impl Client {
    /// Open a wire consumer on one physical topic name.
    pub(crate) async fn create_topic_reader(
        &self,
        topic: &str,
        sub: &str,
        mode: &str,
    ) -> Result<TopicReader> {
        self.create_topic_reader_existing(topic, sub, mode, false)
            .await
    }

    /// Subscribe; `require_existing` fails with TopicNotFound when the topic index is missing.
    pub(crate) async fn create_topic_reader_existing(
        &self,
        topic: &str,
        sub: &str,
        mode: &str,
        require_existing: bool,
    ) -> Result<TopicReader> {
        let mode = if mode.is_empty() {
            MODE_EXCLUSIVE
        } else {
            mode
        };
        let cid = self.shared.consumer_id_gen.fetch_add(1, Ordering::Relaxed) + 1;
        let inbox = self.shared.register_consumer(cid).await;
        let mut last = None;
        let deadline = retry_deadline(self.shared.retry_timeout);
        let mut i = 0usize;
        while retry_pending(deadline) {
            let attempt = i;
            i += 1;
            let mut body = json!({
                fields::TOPIC: topic,
                fields::SUBSCRIPTION: sub,
                fields::MODE: mode,
                fields::INITIAL_POSITION: INITIAL_EARLIEST,
                fields::CONSUMER_ID: cid,
            });
            if require_existing {
                body[fields::REQUIRE_EXISTING] = json!(true);
            }
            match self.shared.round_trip(types::SUBSCRIBE, body, &[]).await {
                Ok(fr) => {
                    if let Some(code) = fr.header.broker_err.as_deref() {
                        if code != err::OK && !code.is_empty() {
                            if retryable(code) {
                                let _ = self.shared.migrate_on_not_owner(topic, code).await;
                                last = Some(Error::Protocol(format!("subscribe: {code}")));
                                tokio::time::sleep(backoff(attempt)).await;
                                continue;
                            }
                            self.shared.unregister_consumer(cid).await;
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
                    self.shared.rebind_consumer(cid, echo).await;
                    self.shared
                        .remember_consumer(
                            echo,
                            LiveConsumer {
                                topic: topic.into(),
                                sub: sub.into(),
                                mode: mode.into(),
                                last_flow: 0,
                            },
                        )
                        .await;
                    return Ok(TopicReader {
                        shared: Arc::clone(&self.shared),
                        consumer_id: echo,
                        inbox: Arc::new(Mutex::new(inbox)),
                    });
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(attempt)).await;
                }
            }
        }
        self.shared.unregister_consumer(cid).await;
        Err(last.unwrap_or_else(|| Error::Protocol("subscribe failed".into())))
    }

    /// Subscribe to a logical topic via Proxy (design/14). DLQ stays off.
    ///
    /// Steps: open one wire Subscribe on the logical name; Proxy fans out / merges.
    pub async fn subscribe(&self, topic: &str, sub: &str, mode: &str) -> Result<Consumer> {
        self.subscribe_opts(topic, sub, mode, None, None).await
    }

    /// Enable client-side DLQ (design 18 §5.1).
    ///
    /// Steps:
    /// 1. Require `policy.topic` and `policy.subscription`.
    /// 2. Subscribe the DLQ topic with `requireExisting`, then Close that pin consumer
    ///    so a later Exclusive consume is not busy; the durable cursor remains.
    /// 3. Open a DLQ Producer with `requireExisting`.
    /// 4. Subscribe the original topic. [`Consumer::receive`] writes overflow to DLQ then Acks.
    pub async fn subscribe_with_dead_letter(
        &self,
        topic: &str,
        sub: &str,
        mode: &str,
        policy: DeadLetterPolicy,
    ) -> Result<Consumer> {
        if policy.topic.is_empty() || policy.subscription.is_empty() {
            return Err(Error::Protocol(
                "dlq requires topic and subscription".into(),
            ));
        }
        let mut pin = self
            .create_topic_reader_existing(&policy.topic, &policy.subscription, MODE_EXCLUSIVE, true)
            .await?;
        pin.close_wire().await;
        let w = self
            .create_topic_writer_existing(
                &policy.topic,
                &format!("dlq-{}", policy.subscription),
                false,
                true,
            )
            .await?;
        let producer = Producer {
            writers: vec![w],
            _clients: Vec::new(),
        };
        self.subscribe_opts(topic, sub, mode, Some(policy), Some(producer))
            .await
    }

    async fn subscribe_opts(
        &self,
        topic: &str,
        sub: &str,
        mode: &str,
        dlq: Option<DeadLetterPolicy>,
        dlq_producer: Option<Producer>,
    ) -> Result<Consumer> {
        let mode = if mode.is_empty() {
            MODE_EXCLUSIVE
        } else {
            mode
        };
        let (tx, rx) = mpsc::channel::<Result<Message>>(64);
        let rd = self.create_topic_reader(topic, sub, mode).await?;
        let tx2 = tx.clone();
        let topic2 = topic.to_string();
        let pump = rd.clone();
        let join = tokio::spawn(async move {
            loop {
                match pump.recv_message().await {
                    Ok(mut msg) => {
                        msg.partition = Some(0);
                        msg.topic = Some(topic2.clone());
                        if tx2.send(Ok(msg)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx2.send(Err(e)).await;
                        break;
                    }
                }
            }
        });
        drop(tx);
        Ok(Consumer {
            readers: vec![(0, rd)],
            _clients: Vec::new(),
            inbox_rx: rx,
            _joins: vec![join],
            mode: mode.into(),
            dlq,
            dlq_producer,
        })
    }
}

impl Consumer {
    pub fn num_partitions(&self) -> usize {
        self.readers.len()
    }

    pub async fn flow(&self, permits: i32) -> Result<()> {
        let n = self.readers.len() as i32;
        if n == 0 {
            return Err(Error::Protocol("consumer closed".into()));
        }
        if permits <= 0 {
            return Ok(());
        }
        let each = permits / n;
        let rem = permits % n;
        for (i, (_, rd)) in self.readers.iter().enumerate() {
            let mut p = each;
            if i == 0 {
                p += rem;
            }
            if p > 0 {
                rd.shared.note_flow(rd.consumer_id, p).await;
                rd.flow(p).await?;
            }
        }
        Ok(())
    }

    /// Next business message. Overflow under an enabled DLQ policy is written then Acked.
    ///
    /// DLQ send failure Nacks the original and returns the error (does not Ack).
    pub async fn receive(&mut self) -> Result<Message> {
        loop {
            let msg = self
                .inbox_rx
                .recv()
                .await
                .ok_or_else(|| Error::Protocol("consumer inbox closed".into()))??;
            if let Some(policy) = &self.dlq {
                if msg.redelivery > policy.max_redeliver() {
                    if let Err(e) = self.publish_dead_letter(&msg).await {
                        let _ = self.nack(&msg).await;
                        return Err(e);
                    }
                    self.ack_after_dead_letter(&msg).await?;
                    continue;
                }
            }
            return Ok(msg);
        }
    }

    async fn publish_dead_letter(&self, msg: &Message) -> Result<()> {
        let producer = self
            .dlq_producer
            .as_ref()
            .ok_or_else(|| Error::Protocol("dlq producer missing".into()))?;
        let mut header = msg.header.clone();
        if header.properties.len() < MAX_PROPERTY_KEYS {
            if let Some(t) = &msg.topic {
                header
                    .properties
                    .insert(dlq_props::ORIGIN_TOPIC.into(), t.clone());
            }
            let id = match msg.batch_index {
                Some(bi) => format!("{}:{}:{bi}", msg.ledger_id, msg.entry_id),
                None => format!("{}:{}", msg.ledger_id, msg.entry_id),
            };
            header
                .properties
                .insert(dlq_props::ORIGIN_MESSAGE_ID.into(), id);
        }
        producer.send_with_header(header, &msg.payload).await?;
        Ok(())
    }

    async fn ack_after_dead_letter(&self, msg: &Message) -> Result<()> {
        if self.mode == MODE_SHARED || self.mode == MODE_KEY_SHARED {
            self.ack_individual(msg).await
        } else {
            self.ack_cumulative(msg).await
        }
    }

    pub async fn ack_cumulative(&self, msg: &Message) -> Result<()> {
        let rd = self.reader_for(msg)?;
        rd.ack_cumulative(msg.ledger_id, msg.entry_id as i64).await
    }

    /// Individual ack of one MessageID (required for Shared / Key_Shared).
    pub async fn ack_individual(&self, msg: &Message) -> Result<()> {
        let rd = self.reader_for(msg)?;
        rd.ack_individual(msg.ledger_id, msg.entry_id as i64).await
    }

    /// Ask the Broker to redeliver `msg`.
    pub async fn nack(&self, msg: &Message) -> Result<()> {
        let rd = self.reader_for(msg)?;
        rd.nack(msg.ledger_id, msg.entry_id, msg.redelivery).await
    }

    fn reader_for(&self, msg: &Message) -> Result<&TopicReader> {
        let part = msg
            .partition
            .ok_or_else(|| Error::Protocol("message missing partition".into()))?;
        self.readers
            .iter()
            .find(|(i, _)| *i == part)
            .map(|(_, rd)| rd)
            .ok_or_else(|| Error::Protocol(format!("shard {part} not found")))
    }

    /// Send CloseConsumer for each shard and drop local readers.
    ///
    /// Steps: CloseConsumer on the Client session → close DLQ producer → clear readers.
    /// The Client TCP stays open.
    pub async fn close(&mut self) {
        for (_, rd) in self.readers.drain(..) {
            let _ = rd.shared.close_consumer_wire(rd.consumer_id).await;
        }
        if let Some(p) = self.dlq_producer.as_mut() {
            p.close().await;
        }
        self._joins.clear();
    }
}

#[derive(Clone)]
pub(crate) struct TopicReader {
    shared: Arc<Shared>,
    consumer_id: u64,
    inbox: Arc<Mutex<mpsc::Receiver<Frame>>>,
}

impl TopicReader {
    /// Wait for the next Message addressed to this consumerId.
    ///
    /// Steps: pop one frame from this reader's inbox; map ledger/entry/batchIndex + payload.
    /// Returns a protocol error when the connection drops the sender.
    pub async fn recv_message(&self) -> Result<Message> {
        let mut rx = self.inbox.lock().await;
        let fr = rx
            .recv()
            .await
            .ok_or_else(|| Error::Protocol("consumer inbox closed".into()))?;
        Ok(message_from_frame(fr))
    }

    pub async fn flow(&self, permits: i32) -> Result<()> {
        self.shared.ensure_session().await?;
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
        let body = json!({
            fields::CONSUMER_ID: self.consumer_id,
            fields::CUMULATIVE: {
                fields::LEDGER_ID: ledger_id,
                fields::ENTRY_ID: entry_id
            }
        });
        self.ack_round_trip(body).await
    }

    pub async fn ack_individual(&self, ledger_id: u64, entry_id: i64) -> Result<()> {
        let body = json!({
            fields::CONSUMER_ID: self.consumer_id,
            fields::INDIVIDUAL: [{
                fields::LEDGER_ID: ledger_id,
                fields::ENTRY_ID: entry_id
            }]
        });
        self.ack_round_trip(body).await
    }

    async fn ack_round_trip(&self, body: serde_json::Value) -> Result<()> {
        let deadline = retry_deadline(self.shared.retry_timeout);
        let mut i = 0usize;
        let mut last = None;
        while retry_pending(deadline) {
            match self.shared.round_trip(types::ACK, body.clone(), &[]).await {
                Ok(_) => return Ok(()),
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(backoff(i)).await;
                    i += 1;
                }
            }
        }
        Err(last.unwrap_or(Error::Timeout))
    }

    pub async fn nack(&self, ledger_id: u64, entry_id: u64, redelivery: u32) -> Result<()> {
        self.shared.ensure_session().await?;
        let id = self.shared.req.fetch_add(1, Ordering::Relaxed) + 1;
        let header = Header {
            type_: types::NACK.into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                fields::CONSUMER_ID: self.consumer_id,
                fields::LEDGER_ID: ledger_id,
                fields::ENTRY_ID: entry_id,
                fields::REDELIVERY: redelivery
            })),
        };
        let mut w = self.shared.writer.lock().await;
        encode_write(&mut *w, &header, &[]).await?;
        Ok(())
    }

    async fn close_wire(&mut self) {
        let _ = self.shared.close_consumer_wire(self.consumer_id).await;
    }
}
