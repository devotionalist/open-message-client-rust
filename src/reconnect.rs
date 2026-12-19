//! Unit tests: a dropped Proxy session is restored with the same producer/consumer ids.

#![cfg(test)]

use crate::wire::{decode_read, encode_write, fields, types, Header};
use crate::{Client, Config, ProducerOptions};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

const TYPE_CONNECTED: &str = "Connected";
const TYPE_PRODUCER_SUCCESS: &str = "ProducerSuccess";
const TYPE_SUBSCRIBE_SUCCESS: &str = "SubscribeSuccess";
const TYPE_LOOKUP_RESPONSE: &str = "LookupResponse";

#[tokio::test]
async fn reconnect_restores_producer_and_consumer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connects = Arc::new(AtomicUsize::new(0));
    let producer_ids = Arc::new(Mutex::new(Vec::new()));
    let consumer_ids = Arc::new(Mutex::new(Vec::new()));
    let close_producer = Arc::new(AtomicUsize::new(0));
    let close_consumer = Arc::new(AtomicUsize::new(0));

    let connects2 = Arc::clone(&connects);
    let producer_ids2 = Arc::clone(&producer_ids);
    let consumer_ids2 = Arc::clone(&consumer_ids);
    let close_producer2 = Arc::clone(&close_producer);
    let close_consumer2 = Arc::clone(&close_consumer);
    tokio::spawn(async move {
        loop {
            let (sock, _) = match listener.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            let gen = connects2.fetch_add(1, Ordering::Relaxed) + 1;
            let producer_ids = Arc::clone(&producer_ids2);
            let consumer_ids = Arc::clone(&consumer_ids2);
            let close_producer = Arc::clone(&close_producer2);
            let close_consumer = Arc::clone(&close_consumer2);
            tokio::spawn(async move {
                handle_conn(
                    sock,
                    gen,
                    producer_ids,
                    consumer_ids,
                    close_producer,
                    close_consumer,
                )
                .await;
            });
        }
    });

    let mut cfg = Config::default();
    cfg.service_url = addr.to_string();
    cfg.request_timeout = std::time::Duration::from_secs(2);
    cfg.retry_timeout = std::time::Duration::from_secs(6);
    let client = Client::connect(cfg).await.unwrap();
    let mut producer = client
        .create_producer(
            "tenant/ns/reconnect",
            "p-reconnect",
            true,
            ProducerOptions::default(),
        )
        .await
        .unwrap();
    let mut consumer = client
        .subscribe("tenant/ns/reconnect", "sub-reconnect", "Exclusive")
        .await
        .unwrap();

    let mut restored = false;
    for _ in 0..40 {
        if consumer.flow(5).await.is_ok() {
            let n = connects.load(Ordering::Relaxed);
            let prods = producer_ids.lock().unwrap().clone();
            let subs = consumer_ids.lock().unwrap().clone();
            if n >= 2 && prods.len() >= 2 && subs.len() >= 2 {
                assert_eq!(prods[0], prods[1]);
                assert_eq!(subs[0], subs[1]);
                restored = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(restored, "reconnect restore did not complete");
    producer.close().await;
    consumer.close().await;
    assert!(close_producer.load(Ordering::Relaxed) >= 1);
    assert!(close_consumer.load(Ordering::Relaxed) >= 1);
}

async fn handle_conn(
    mut sock: tokio::net::TcpStream,
    gen: usize,
    producer_ids: Arc<Mutex<Vec<u64>>>,
    consumer_ids: Arc<Mutex<Vec<u64>>>,
    close_producer: Arc<AtomicUsize>,
    close_consumer: Arc<AtomicUsize>,
) {
    loop {
        let fr = match decode_read(&mut sock).await {
            Ok(fr) => fr,
            Err(_) => break,
        };
        match fr.header.type_.as_str() {
            types::CONNECT => {
                reply(&mut sock, TYPE_CONNECTED, fr.header.request_id, None).await;
            }
            types::PRODUCER => {
                let pid = fr
                    .header
                    .body
                    .as_ref()
                    .and_then(|b| b.get(fields::PRODUCER_ID))
                    .and_then(|v| v.as_u64())
                    .unwrap();
                producer_ids.lock().unwrap().push(pid);
                reply(
                    &mut sock,
                    TYPE_PRODUCER_SUCCESS,
                    fr.header.request_id,
                    Some(json!({ (fields::PRODUCER_ID): pid })),
                )
                .await;
            }
            types::SUBSCRIBE => {
                let cid = fr
                    .header
                    .body
                    .as_ref()
                    .and_then(|b| b.get(fields::CONSUMER_ID))
                    .and_then(|v| v.as_u64())
                    .unwrap();
                consumer_ids.lock().unwrap().push(cid);
                reply(
                    &mut sock,
                    TYPE_SUBSCRIBE_SUCCESS,
                    fr.header.request_id,
                    Some(json!({ (fields::CONSUMER_ID): cid })),
                )
                .await;
                if gen == 1 {
                    break;
                }
            }
            types::LOOKUP => {
                reply(
                    &mut sock,
                    TYPE_LOOKUP_RESPONSE,
                    fr.header.request_id,
                    Some(json!({ (fields::BROKER_URL): "127.0.0.1:1" })),
                )
                .await;
            }
            types::CLOSE_PRODUCER => {
                close_producer.fetch_add(1, Ordering::Relaxed);
                reply(
                    &mut sock,
                    types::CLOSE_PRODUCER_SUCCESS,
                    fr.header.request_id,
                    None,
                )
                .await;
            }
            types::CLOSE_CONSUMER => {
                close_consumer.fetch_add(1, Ordering::Relaxed);
                reply(
                    &mut sock,
                    types::CLOSE_CONSUMER_SUCCESS,
                    fr.header.request_id,
                    None,
                )
                .await;
            }
            _ => {}
        }
    }
}

async fn reply(
    sock: &mut tokio::net::TcpStream,
    type_: &str,
    request_id: u64,
    body: Option<serde_json::Value>,
) {
    let header = Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body,
    };
    encode_write(sock, &header, &[]).await.unwrap();
}
