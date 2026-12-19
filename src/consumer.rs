//! Consumer API and per-topic wire reader.

use crate::wire::{encode_write, err, fields, retryable, types, Frame, Header};
use crate::{
    backoff, message_from_frame, retry_deadline, retry_pending, Client, Error, LiveConsumer,
    Message, Result, Shared, SharedExt, INITIAL_EARLIEST, MODE_EXCLUSIVE,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

/// Receives from a logical topic (one wire session per physical shard; merged Receive).
pub struct Consumer {
    readers: Vec<(usize, TopicReader)>,
    _clients: Vec<Client>,
    inbox_rx: mpsc::Receiver<Result<Message>>,
    _joins: Vec<tokio::task::JoinHandle<()>>,
}

impl Client {
    /// Open a wire consumer on one physical topic name.
    pub(crate) async fn create_topic_reader(
        &self,
        topic: &str,
        sub: &str,
        mode: &str,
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

    /// Subscribe to a logical topic via Proxy (design/14).
    ///
    /// Steps: open one wire Subscribe on the logical name; Proxy fans out / merges.
    pub async fn subscribe(&self, topic: &str, sub: &str, mode: &str) -> Result<Consumer> {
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

    pub async fn receive(&mut self) -> Result<Message> {
        self.inbox_rx
            .recv()
            .await
            .ok_or_else(|| Error::Protocol("consumer inbox closed".into()))?
    }

    pub async fn ack_cumulative(&self, msg: &Message) -> Result<()> {
        let part = msg
            .partition
            .ok_or_else(|| Error::Protocol("message missing partition".into()))?;
        let (_, rd) = self
            .readers
            .iter()
            .find(|(i, _)| *i == part)
            .ok_or_else(|| Error::Protocol(format!("shard {part} not found")))?;
        rd.ack_cumulative(msg.ledger_id, msg.entry_id as i64).await
    }

    /// Send CloseConsumer for each shard and drop local readers.
    ///
    /// Steps: CloseConsumer on the Client session → clear readers. The Client TCP stays open.
    pub async fn close(&mut self) {
        for (_, rd) in self.readers.drain(..) {
            let _ = rd.shared.close_consumer_wire(rd.consumer_id).await;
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
}
