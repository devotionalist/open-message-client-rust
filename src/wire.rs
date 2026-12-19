//! OM wire framing and retryable broker error codes.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAGIC: u16 = 0x4F4D;
pub const VERSION: u8 = 1;

/// Wire `Header.type` values used by this client.
pub mod types {
    pub const CONNECT: &str = "Connect";
    pub const LOOKUP: &str = "Lookup";
    pub const PRODUCER: &str = "Producer";
    pub const SEND: &str = "Send";
    pub const SEND_RECEIPT: &str = "SendReceipt";
    pub const BATCH_SEND: &str = "BatchSend";
    pub const BATCH_SEND_RECEIPT: &str = "BatchSendReceipt";
    pub const BATCH_SEND_ERROR: &str = "BatchSendError";
    pub const SUBSCRIBE: &str = "Subscribe";
    pub const FLOW: &str = "Flow";
    pub const ACK: &str = "Ack";
    pub const MESSAGE: &str = "Message";
    pub const CLOSE_PRODUCER: &str = "CloseProducer";
    pub const CLOSE_CONSUMER: &str = "CloseConsumer";
    pub const CLOSE_PRODUCER_SUCCESS: &str = "CloseProducerSuccess";
    pub const CLOSE_CONSUMER_SUCCESS: &str = "CloseConsumerSuccess";
}

/// Wire `brokerErr` / SendError `code` values.
pub mod err {
    pub const OK: &str = "OK";
    pub const NOT_OWNER: &str = "NotOwner";
    pub const FENCED: &str = "Fenced";
    pub const TIMEOUT: &str = "Timeout";
    pub const UNAVAILABLE: &str = "Unavailable";
    pub const QUOTA_EXCEEDED: &str = "QuotaExceeded";
    pub const AUTH_FAILED: &str = "AuthFailed";
}

/// JSON body field names.
pub mod fields {
    pub const TOPIC: &str = "topic";
    pub const BROKER_URL: &str = "brokerUrl";
    pub const PRODUCER_NAME: &str = "producerName";
    pub const PRODUCER_ID: &str = "producerId";
    pub const ENABLE_IDEMPOTENCY: &str = "enableIdempotency";
    pub const SEQUENCE_ID: &str = "sequenceId";
    /// Optional Send routing key (Proxy: FNV-1a32 % N).
    pub const PARTITION_KEY: &str = "partitionKey";
    pub const SUBSCRIPTION: &str = "subscription";
    pub const MODE: &str = "mode";
    pub const INITIAL_POSITION: &str = "initialPosition";
    pub const CONSUMER_ID: &str = "consumerId";
    pub const PERMITS: &str = "permits";
    pub const LEDGER_ID: &str = "ledgerId";
    pub const ENTRY_ID: &str = "entryId";
    pub const BATCH_INDEX: &str = "batchIndex";
    pub const MESSAGES: &str = "messages";
    pub const RESULTS: &str = "results";
    pub const PAYLOAD_LEN: &str = "payloadLen";
    pub const CODE: &str = "code";
    pub const MESSAGE: &str = "message";
    pub const PROTOCOL_VERSION: &str = "protocolVersion";
    pub const CLIENT_VERSION: &str = "clientVersion";
    pub const AUTH_TOKEN: &str = "authToken";
    pub const CUMULATIVE: &str = "cumulative";
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    #[serde(rename = "type")]
    pub type_: String,
    pub request_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker_err: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct Frame {
    pub header: Header,
    pub payload: Vec<u8>,
}

/// Encode one OM frame and write it to `w`.
///
/// Steps: serialize header JSON → write magic/version/total/header_len/header/payload → flush.
pub async fn encode_write<W: AsyncWrite + Unpin>(
    w: &mut W,
    header: &Header,
    payload: &[u8],
) -> io::Result<()> {
    let hb =
        serde_json::to_vec(header).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if hb.len() > 0xffff {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "header too large",
        ));
    }
    let total = 2 + hb.len() + payload.len();
    let mut pref = [0u8; 7];
    pref[0..2].copy_from_slice(&MAGIC.to_be_bytes());
    pref[2] = VERSION;
    pref[3..7].copy_from_slice(&(total as u32).to_be_bytes());
    w.write_all(&pref).await?;
    w.write_all(&(hb.len() as u16).to_be_bytes()).await?;
    w.write_all(&hb).await?;
    w.write_all(payload).await?;
    w.flush().await?;
    Ok(())
}

/// Read one OM frame from `r`.
///
/// Steps: read 7-byte prefix → validate magic/version/total → read body → parse header JSON + payload.
pub async fn decode_read<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Frame> {
    let mut pref = [0u8; 7];
    r.read_exact(&mut pref).await?;
    let magic = u16::from_be_bytes([pref[0], pref[1]]);
    if magic != MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad magic"));
    }
    if pref[2] != VERSION {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad version"));
    }
    let total = u32::from_be_bytes([pref[3], pref[4], pref[5], pref[6]]) as usize;
    if total < 2 || total > 8 << 20 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad total_len"));
    }
    let mut body = vec![0u8; total];
    r.read_exact(&mut body).await?;
    let hlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    if hlen + 2 > body.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad header_len"));
    }
    let header: Header = serde_json::from_slice(&body[2..2 + hlen])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let payload = body[2 + hlen..].to_vec();
    Ok(Frame { header, payload })
}

/// Whether a broker error code is safe for client retry / failover (design/21, user errors-and-retries).
///
/// Steps: match `code` against the fixed retryable set.
pub fn retryable(code: &str) -> bool {
    matches!(
        code,
        err::NOT_OWNER | err::FENCED | err::TIMEOUT | err::UNAVAILABLE | err::QUOTA_EXCEEDED
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_set() {
        assert!(retryable(err::NOT_OWNER));
        assert!(retryable(err::TIMEOUT));
        assert!(!retryable(err::AUTH_FAILED));
        assert!(!retryable("TopicNotFound"));
    }
}
