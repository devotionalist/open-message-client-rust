//! open-message Rust client (OM framing over TCP).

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
use wire::{decode_read, encode_write, retryable, Frame, Header};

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

#[derive(Clone, Debug)]
pub struct Config {
    pub service_url: String,
    pub auth_token: String,
    pub max_retries: usize,
    pub request_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            service_url: "127.0.0.1:6650".into(),
            auth_token: String::new(),
            max_retries: 8,
            request_timeout: Duration::from_secs(10),
        }
    }
}

struct Shared {
    writer: Mutex<WriteHalf<TcpStream>>,
    wait: Mutex<HashMap<u64, oneshot::Sender<Frame>>>,
    inbox_tx: mpsc::Sender<Frame>,
    req: AtomicU64,
    cfg: Config,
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

impl Client {
    pub async fn connect(mut cfg: Config) -> Result<Self> {
        cfg.service_url = dial_addr(&cfg.service_url);
        if cfg.service_url.is_empty() {
            return Err(Error::Protocol("service_url required (Proxy host:port)".into()));
        }
        let stream = TcpStream::connect(&cfg.service_url).await?;
        let (reader, writer) = tokio::io::split(stream);
        let (inbox_tx, inbox_rx) = mpsc::channel(256);
        let shared = Arc::new(Shared {
            writer: Mutex::new(writer),
            wait: Mutex::new(HashMap::new()),
            inbox_tx,
            req: AtomicU64::new(0),
            cfg,
        });
        tokio::spawn(read_loop(reader, Arc::clone(&shared)));
        let client = Self {
            shared,
            inbox_rx: Mutex::new(inbox_rx),
        };
        let body = json!({
            "protocolVersion": 1,
            "clientVersion": "open-message-client-rust/0.1",
            "authToken": client.shared.cfg.auth_token,
        });
        let fr = client.round_trip("Connect", body, &[]).await?;
        if fr.header.broker_err.as_deref() == Some("AuthFailed") {
            return Err(Error::AuthFailed);
        }
        Ok(client)
    }

    async fn round_trip(&self, type_: &str, body: Value, payload: &[u8]) -> Result<Frame> {
        let id = self.shared.req.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = oneshot::channel();
        self.shared.wait.lock().await.insert(id, tx);
        let header = Header {
            type_: type_.into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(body),
        };
        {
            let mut w = self.shared.writer.lock().await;
            encode_write(&mut *w, &header, payload).await?;
        }
        match tokio::time::timeout(self.shared.cfg.request_timeout, rx).await {
            Ok(Ok(fr)) => Ok(fr),
            Ok(Err(_)) => Err(Error::Protocol("response channel closed".into())),
            Err(_) => {
                self.shared.wait.lock().await.remove(&id);
                Err(Error::Timeout)
            }
        }
    }

    pub async fn create_producer(
        &self,
        topic: &str,
        name: &str,
        idempotent: bool,
    ) -> Result<Producer> {
        let mut last = None;
        for i in 0..self.shared.cfg.max_retries {
            let body = json!({
                "topic": topic,
                "producerName": name,
                "enableIdempotency": idempotent,
            });
            match self.round_trip("Producer", body, &[]).await {
                Ok(fr) => {
                    if let Some(err) = fr.header.broker_err.as_deref() {
                        if err != "OK" && !err.is_empty() {
                            if retryable(err) {
                                last = Some(Error::Protocol(err.into()));
                                tokio::time::sleep(Duration::from_millis(50 * (i as u64 + 1))).await;
                                continue;
                            }
                            return Err(Error::Protocol(format!("producer: {err}")));
                        }
                    }
                    let pid = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get("producerId"))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    return Ok(Producer {
                        client: self.shared.clone(),
                        topic: topic.into(),
                        name: name.into(),
                        producer_id: pid,
                        idempotent,
                        seq: AtomicU64::new(0),
                    });
                }
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(Duration::from_millis(50 * (i as u64 + 1))).await;
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Protocol("producer failed".into())))
    }

    pub async fn subscribe(&self, topic: &str, sub: &str, mode: &str) -> Result<Consumer> {
        let mode = if mode.is_empty() { "Exclusive" } else { mode };
        let body = json!({
            "topic": topic,
            "subscription": sub,
            "mode": mode,
            "initialPosition": "Earliest",
        });
        let fr = self.round_trip("Subscribe", body, &[]).await?;
        if let Some(err) = fr.header.broker_err.as_deref() {
            if err != "OK" && !err.is_empty() {
                return Err(Error::Protocol(format!("subscribe: {err}")));
            }
        }
        let cid = fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get("consumerId"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        Ok(Consumer {
            shared: self.shared.clone(),
            consumer_id: cid,
        })
    }

    /// Receive next pushed Message frame (shared connection inbox).
    pub async fn receive(&self) -> Result<Message> {
        let mut rx = self.inbox_rx.lock().await;
        let fr = rx.recv().await.ok_or_else(|| Error::Protocol("inbox closed".into()))?;
        let body = fr.header.body.unwrap_or(Value::Null);
        Ok(Message {
            ledger_id: body.get("ledgerId").and_then(|v| v.as_u64()).unwrap_or(0),
            entry_id: body.get("entryId").and_then(|v| v.as_u64()).unwrap_or(0),
            payload: fr.payload,
        })
    }
}

async fn read_loop(mut reader: ReadHalf<TcpStream>, shared: Arc<Shared>) {
    loop {
        match decode_read(&mut reader).await {
            Ok(fr) => {
                if fr.header.type_ == "Message" {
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

pub struct Producer {
    client: Arc<Shared>,
    topic: String,
    name: String,
    producer_id: u64,
    idempotent: bool,
    seq: AtomicU64,
}

impl Producer {
    pub async fn send(&self, payload: &[u8]) -> Result<(u64, u64)> {
        let sequence_id = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut last = None;
        for i in 0..self.client.cfg.max_retries {
            let body = json!({
                "producerId": self.producer_id,
                "sequenceId": sequence_id,
            });
            let header = Header {
                type_: "Send".into(),
                request_id: self.client.req.fetch_add(1, Ordering::Relaxed) + 1,
                correlation: None,
                broker_err: None,
                body: Some(body),
            };
            let (tx, rx) = oneshot::channel();
            self.client.wait.lock().await.insert(header.request_id, tx);
            {
                let mut w = self.client.writer.lock().await;
                if let Err(e) = encode_write(&mut *w, &header, payload).await {
                    last = Some(e.into());
                    continue;
                }
            }
            match tokio::time::timeout(self.client.cfg.request_timeout, rx).await {
                Ok(Ok(fr)) if fr.header.type_ == "SendReceipt" => {
                    let b = fr.header.body.unwrap_or(Value::Null);
                    let lid = b.get("ledgerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let eid = b.get("entryId").and_then(|v| v.as_u64()).unwrap_or(0);
                    return Ok((lid, eid));
                }
                Ok(Ok(fr)) => {
                    let code = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get("code"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    if retryable(code)
                        || fr
                            .header
                            .broker_err
                            .as_deref()
                            .map(retryable)
                            .unwrap_or(false)
                    {
                        last = Some(Error::Protocol(code.into()));
                        tokio::time::sleep(Duration::from_millis(50 * (i as u64 + 1))).await;
                        continue;
                    }
                    return Err(Error::Protocol(format!("send: {code}")));
                }
                Ok(Err(_)) => last = Some(Error::Protocol("channel closed".into())),
                Err(_) => last = Some(Error::Timeout),
            }
        }
        let _ = (&self.topic, &self.name, self.idempotent);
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
            type_: "Flow".into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(json!({"consumerId": self.consumer_id, "permits": permits})),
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
            type_: "Ack".into(),
            request_id: id,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                "consumerId": self.consumer_id,
                "cumulative": {"ledgerId": ledger_id, "entryId": entry_id}
            })),
        };
        {
            let mut w = self.shared.writer.lock().await;
            encode_write(&mut *w, &header, &[]).await?;
        }
        match tokio::time::timeout(self.shared.cfg.request_timeout, rx).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(Error::Protocol("ack channel closed".into())),
            Err(_) => Err(Error::Timeout),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Message {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub payload: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::wire::{decode_read, encode_write, Header};
    use serde_json::json;
    use tokio::io::duplex;

    #[tokio::test]
    async fn frame_roundtrip() {
        let (mut client, mut server) = duplex(1024);
        let header = Header {
            type_: "Connect".into(),
            request_id: 7,
            correlation: None,
            broker_err: None,
            body: Some(json!({"protocolVersion":1,"clientVersion":"test"})),
        };
        encode_write(&mut client, &header, b"hi").await.unwrap();
        let fr = decode_read(&mut server).await.unwrap();
        assert_eq!(fr.header.type_, "Connect");
        assert_eq!(fr.header.request_id, 7);
        assert_eq!(fr.payload, b"hi");
    }
}
