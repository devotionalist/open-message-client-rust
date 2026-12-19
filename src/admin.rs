//! Topic metadata (Admin HTTP).

use crate::{Client, Config, Error, Result};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

impl Config {
    /// Resolve Admin HTTP base (`admin_url` or `http://{service host}:8080`).
    pub fn admin_base(&self) -> Result<String> {
        let u = self.admin_url.trim();
        if !u.is_empty() {
            return Ok(u.trim_end_matches('/').to_string());
        }
        let host = crate::dial_addr(&self.service_url);
        if host.is_empty() {
            return Err(Error::Protocol(
                "admin_url required (or service_url to derive :8080)".into(),
            ));
        }
        let host_only = host
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(host.as_str());
        Ok(format!("http://{host_only}:8080"))
    }
}

/// Minimal HTTP/1.1 GET for Admin JSON.
pub(crate) async fn admin_get_json(base: &str, path: &str, token: &str) -> Result<Value> {
    let base = base.trim_end_matches('/');
    let full = format!("{base}{path}");
    let without = full
        .strip_prefix("http://")
        .ok_or_else(|| Error::Protocol("admin_url must be http://".into()))?;
    let (hostport, req_path) = match without.find('/') {
        Some(i) => (&without[..i], &without[i..]),
        None => (without, "/"),
    };
    let addr = if hostport.contains(':') {
        hostport.to_string()
    } else {
        format!("{hostport}:80")
    };
    let mut stream = TcpStream::connect(&addr).await.map_err(Error::Io)?;
    let mut req = format!("GET {req_path} HTTP/1.1\r\nHost: {hostport}\r\nConnection: close\r\n");
    if !token.is_empty() {
        req.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.map_err(Error::Io)?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.map_err(Error::Io)?;
    let text = String::from_utf8_lossy(&buf);
    let body = text
        .split("\r\n\r\n")
        .nth(1)
        .ok_or_else(|| Error::Protocol("admin: empty response".into()))?;
    let status = text.lines().next().unwrap_or("");
    if !status.contains("200") {
        return Err(Error::Protocol(format!(
            "admin GET failed: {status} {}",
            body.trim()
        )));
    }
    serde_json::from_str(body.trim()).map_err(|e| Error::Protocol(e.to_string()))
}

/// Physical topic names for a logical topic.
/// Always `{logical}-partition-{i}` for `i in 0..n` (n clamped to ≥1).
pub(crate) fn topic_shards(logical: &str, n: usize) -> Vec<(usize, String)> {
    let n = n.max(1);
    (0..n)
        .map(|i| (i, crate::router::partition_topic(logical, i)))
        .collect()
}

impl Client {
    pub(crate) fn sibling_config(&self) -> Config {
        Config {
            service_url: self.bootstrap_url.clone(),
            admin_url: self.admin_url.clone(),
            auth_token: self.shared.auth_token.clone(),
            max_retries: self.shared.max_retries,
            dial_timeout: self.shared.dial_timeout,
            request_timeout: self.shared.request_timeout,
            retry_timeout: self.shared.retry_timeout,
            disable_batching: self.shared.disable_batching,
            batch_linger: self.shared.batch_linger,
            batch_max_messages: self.shared.batch_max_messages,
            batch_max_bytes: self.shared.batch_max_bytes,
        }
    }

    /// Read Admin `GET .../topics/{topic}/partitions` → shard count (minimum 1).
    pub async fn get_num_partitions(&self, topic: &str) -> Result<usize> {
        let base = self.sibling_config().admin_base()?;
        let path = format!("/admin/v1/topics/{topic}/partitions");
        let v = admin_get_json(&base, &path, &self.shared.auth_token).await?;
        let n = v.get("partitions").and_then(|x| x.as_i64()).unwrap_or(1);
        if n <= 0 {
            Ok(1)
        } else {
            Ok(n as usize)
        }
    }
}
