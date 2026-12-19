//! Unit tests: one Client session delivers Message frames to the matching consumerId.

#![cfg(test)]

use crate::wire::{decode_read, encode_write, fields, types, Header};
use crate::{Client, Config};
use serde_json::json;
use tokio::net::TcpListener;

const TYPE_CONNECTED: &str = "Connected";
const TYPE_SUBSCRIBE_SUCCESS: &str = "SubscribeSuccess";
const TYPE_ACK_RESPONSE: &str = "AckResponse";

#[tokio::test]
async fn subscribe_demux_by_consumer_id() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut sub_ids = Vec::new();
        loop {
            let fr = match decode_read(&mut sock).await {
                Ok(fr) => fr,
                Err(_) => break,
            };
            match fr.header.type_.as_str() {
                types::CONNECT => {
                    let header = Header {
                        type_: TYPE_CONNECTED.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: None,
                    };
                    encode_write(&mut sock, &header, &[]).await.unwrap();
                }
                types::SUBSCRIBE => {
                    let cid = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get(fields::CONSUMER_ID))
                        .and_then(|v| v.as_u64())
                        .unwrap();
                    sub_ids.push(cid);
                    let header = Header {
                        type_: TYPE_SUBSCRIBE_SUCCESS.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: Some(json!({ (fields::CONSUMER_ID): cid })),
                    };
                    encode_write(&mut sock, &header, &[]).await.unwrap();
                    if sub_ids.len() == 2 {
                        push_message(&mut sock, sub_ids[1], 20, b"for-two-a").await;
                        push_message(&mut sock, sub_ids[0], 10, b"for-one").await;
                        push_message(&mut sock, sub_ids[1], 21, b"for-two-b").await;
                    }
                }
                types::ACK => {
                    let header = Header {
                        type_: TYPE_ACK_RESPONSE.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: None,
                    };
                    encode_write(&mut sock, &header, &[]).await.unwrap();
                }
                types::CLOSE_CONSUMER => {
                    let header = Header {
                        type_: types::CLOSE_CONSUMER_SUCCESS.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: None,
                    };
                    encode_write(&mut sock, &header, &[]).await.unwrap();
                }
                types::CLOSE_PRODUCER => {
                    let header = Header {
                        type_: types::CLOSE_PRODUCER_SUCCESS.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: None,
                    };
                    encode_write(&mut sock, &header, &[]).await.unwrap();
                }
                _ => {}
            }
        }
    });

    let mut cfg = Config::default();
    cfg.service_url = addr.to_string();
    cfg.request_timeout = std::time::Duration::from_secs(2);
    let client = Client::connect(cfg).await.unwrap();

    let mut c1 = client
        .subscribe("tenant/ns/one", "sub-one", "Exclusive")
        .await
        .unwrap();
    let mut c2 = client
        .subscribe("tenant/ns/two", "sub-two", "Exclusive")
        .await
        .unwrap();
    c1.flow(10).await.unwrap();
    c2.flow(10).await.unwrap();

    let m1 = c1.receive().await.unwrap();
    assert_eq!(m1.payload, b"for-one");
    let a = c2.receive().await.unwrap();
    let b = c2.receive().await.unwrap();
    assert_eq!(a.payload, b"for-two-a");
    assert_eq!(b.payload, b"for-two-b");
}

async fn push_message(
    sock: &mut tokio::net::TcpStream,
    consumer_id: u64,
    entry_id: u64,
    payload: &[u8],
) {
    let header = Header {
        type_: types::MESSAGE.into(),
        request_id: 0,
        correlation: None,
        broker_err: None,
        body: Some(json!({
            (fields::CONSUMER_ID): consumer_id,
            (fields::LEDGER_ID): 1,
            (fields::ENTRY_ID): entry_id,
        })),
    };
    encode_write(sock, &header, payload).await.unwrap();
}
