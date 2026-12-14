use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAGIC: u16 = 0x4F4D;
pub const VERSION: u8 = 1;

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

pub async fn encode_write<W: AsyncWrite + Unpin>(
    w: &mut W,
    header: &Header,
    payload: &[u8],
) -> io::Result<()> {
    let hb = serde_json::to_vec(header).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if hb.len() > 0xffff {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "header too large"));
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

pub fn retryable(code: &str) -> bool {
    matches!(
        code,
        "NotOwner" | "Fenced" | "Timeout" | "Unavailable" | "QuotaExceeded"
    )
}
