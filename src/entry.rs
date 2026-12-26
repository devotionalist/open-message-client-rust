//! Ledger-entry unpack for packed consume payloads (design 21).

use crate::wire::fields;
use crate::{header_from_body, Error, MessageHeader, Result};
use serde_json::Value;

/// Ledger magic for a single headed message: ASCII `"OMH1"`.
const ENTRY_HEADER_MAGIC: u32 = 0x4F4D_4831;
/// Ledger magic for a packed empty-header batch: ASCII `"OMB1"`.
const ENTRY_BATCH_MAGIC: u32 = 0x4F4D_4231;
/// Ledger magic for a packed headed batch: ASCII `"OMB2"`.
const ENTRY_BATCH_HEADER_MAGIC: u32 = 0x4F4D_4232;

/// One unpacked business message from a ledger entry.
#[derive(Debug, Clone)]
pub(crate) struct StoredMessage {
    pub header: MessageHeader,
    pub payload: Vec<u8>,
}

/// True when `payload` starts with packed-batch magic (`OMB1` / `OMB2`).
pub(crate) fn is_packed_batch_payload(payload: &[u8]) -> bool {
    if payload.len() < 4 {
        return false;
    }
    let magic = u32::from_be_bytes(payload[0..4].try_into().unwrap());
    magic == ENTRY_BATCH_MAGIC || magic == ENTRY_BATCH_HEADER_MAGIC
}

/// Decode a ledger entry into one or more stored messages.
///
/// Steps:
/// 1. `OMH1` → one headed message.
/// 2. `OMB2` → N headed messages.
/// 3. `OMB1` → N empty-header messages.
/// 4. Otherwise treat the whole payload as one empty-header message.
pub(crate) fn unpack_stored_entry(payload: &[u8]) -> Result<Vec<StoredMessage>> {
    if payload.len() >= 4 {
        let magic = u32::from_be_bytes(payload[0..4].try_into().unwrap());
        if magic == ENTRY_HEADER_MAGIC {
            return Ok(vec![unpack_omh1(payload)?]);
        }
        if magic == ENTRY_BATCH_HEADER_MAGIC {
            return unpack_omb2(payload);
        }
        if magic == ENTRY_BATCH_MAGIC {
            return unpack_omb1(payload);
        }
    }
    Ok(vec![StoredMessage {
        header: MessageHeader::default(),
        payload: payload.to_vec(),
    }])
}

fn unpack_omb1(payload: &[u8]) -> Result<Vec<StoredMessage>> {
    if payload.len() < 8 {
        return Err(Error::Protocol("OMB1 entry too short".into()));
    }
    let n = be_u32(payload, 4)? as usize;
    if n == 0 {
        return Err(Error::Protocol("OMB1 num_messages is 0".into()));
    }
    let mut off = 8usize;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let len = be_u32(payload, off)? as usize;
        off += 4;
        let end = off
            .checked_add(len)
            .ok_or_else(|| Error::Protocol(format!("OMB1 overflow at {i}")))?;
        if end > payload.len() {
            return Err(Error::Protocol(format!("OMB1 truncated body at {i}")));
        }
        out.push(StoredMessage {
            header: MessageHeader::default(),
            payload: payload[off..end].to_vec(),
        });
        off = end;
    }
    if off != payload.len() {
        return Err(Error::Protocol("OMB1 trailing bytes".into()));
    }
    Ok(out)
}

fn unpack_omh1(payload: &[u8]) -> Result<StoredMessage> {
    if payload.len() < 12 {
        return Err(Error::Protocol("OMH1 entry too short".into()));
    }
    let header_len = be_u32(payload, 4)? as usize;
    let header_end = 8usize
        .checked_add(header_len)
        .ok_or_else(|| Error::Protocol("OMH1 header overflow".into()))?;
    let payload_off = header_end
        .checked_add(4)
        .ok_or_else(|| Error::Protocol("OMH1 payload len overflow".into()))?;
    if payload_off > payload.len() {
        return Err(Error::Protocol("OMH1 truncated header".into()));
    }
    let body_len = be_u32(payload, header_end)? as usize;
    let body_end = payload_off
        .checked_add(body_len)
        .ok_or_else(|| Error::Protocol("OMH1 payload overflow".into()))?;
    if body_end != payload.len() {
        return Err(Error::Protocol("OMH1 trailing or short payload".into()));
    }
    let header_json: Value = serde_json::from_slice(&payload[8..header_end])
        .map_err(|e| Error::Protocol(e.to_string()))?;
    Ok(StoredMessage {
        header: header_from_body(&header_json),
        payload: payload[payload_off..body_end].to_vec(),
    })
}

fn unpack_omb2(payload: &[u8]) -> Result<Vec<StoredMessage>> {
    if payload.len() < 8 {
        return Err(Error::Protocol("OMB2 entry too short".into()));
    }
    let n = be_u32(payload, 4)? as usize;
    if n == 0 {
        return Err(Error::Protocol("OMB2 num_messages is 0".into()));
    }
    let mut off = 8usize;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let header_len = be_u32(payload, off)? as usize;
        off += 4;
        let header_end = off
            .checked_add(header_len)
            .ok_or_else(|| Error::Protocol(format!("OMB2 header overflow at {i}")))?;
        if header_end + 4 > payload.len() {
            return Err(Error::Protocol(format!("OMB2 truncated header at {i}")));
        }
        let header_json: Value = serde_json::from_slice(&payload[off..header_end])
            .map_err(|e| Error::Protocol(e.to_string()))?;
        off = header_end;
        let body_len = be_u32(payload, off)? as usize;
        off += 4;
        let body_end = off
            .checked_add(body_len)
            .ok_or_else(|| Error::Protocol(format!("OMB2 payload overflow at {i}")))?;
        if body_end > payload.len() {
            return Err(Error::Protocol(format!("OMB2 truncated payload at {i}")));
        }
        out.push(StoredMessage {
            header: header_from_body(&header_json),
            payload: payload[off..body_end].to_vec(),
        });
        off = body_end;
    }
    if off != payload.len() {
        return Err(Error::Protocol(format!(
            "OMB2 trailing {} bytes after {n} messages",
            payload.len() - off
        )));
    }
    Ok(out)
}

fn be_u32(buf: &[u8], off: usize) -> Result<u32> {
    let bytes: [u8; 4] = buf
        .get(off..off + 4)
        .ok_or_else(|| Error::Protocol("truncated u32".into()))?
        .try_into()
        .map_err(|_| Error::Protocol("truncated u32".into()))?;
    Ok(u32::from_be_bytes(bytes))
}

/// Parse `ackSet` indexes from a Message body; missing / invalid → empty.
pub(crate) fn parse_ack_set(body: &Value) -> Vec<u32> {
    body.get(fields::ACK_SET)
        .and_then(|a| a.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_u64().map(|n| n as u32))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pack_omb1(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&ENTRY_BATCH_MAGIC.to_be_bytes());
        out.extend_from_slice(&(parts.len() as u32).to_be_bytes());
        for p in parts {
            out.extend_from_slice(&(p.len() as u32).to_be_bytes());
            out.extend_from_slice(p);
        }
        out
    }

    #[test]
    fn unpack_omb1_and_raw() {
        let packed = pack_omb1(&[b"a", b"bb"]);
        assert!(is_packed_batch_payload(&packed));
        let msgs = unpack_stored_entry(&packed).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].payload, b"a");
        assert_eq!(msgs[1].payload, b"bb");
        let raw = unpack_stored_entry(b"hello").unwrap();
        assert_eq!(raw.len(), 1);
        assert_eq!(raw[0].payload, b"hello");
        assert!(!is_packed_batch_payload(b"hello"));
    }

    #[test]
    fn parse_ack_set_reads_indexes() {
        let body = json!({ (fields::ACK_SET): [0, 2] });
        assert_eq!(parse_ack_set(&body), vec![0, 2]);
        assert!(parse_ack_set(&json!({})).is_empty());
    }
}
