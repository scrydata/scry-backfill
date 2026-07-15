//! Integration test: the producer sends a batch over a real TLS handshake to
//! an `https://` receiver endpoint.
//!
//! This proves the producer half of scry-platform issue #12 acceptance
//! criterion #2 ("Backfill client can establish a TLS connection to the
//! receiver"): the client trusts only a self-signed test CA and connects to
//! `https://`, so a genuine TLS handshake must succeed for the POST to be
//! delivered.

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use axum_server::tls_rustls::RustlsConfig;
use scry_backfill_pg::producer::{ProducerConfig, StreamProducer};
use scry_protocol::database_event::{
    BatchBuilder, ColumnValue, DatabaseEventBuilder, Row, TypeTag,
};
use serde_json::{json, Value};
use std::net::TcpListener as StdTcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Default)]
struct HitCounter(Arc<AtomicUsize>);

async fn cdc_binary_handler(State(hits): State<HitCounter>) -> Json<Value> {
    hits.0.fetch_add(1, Ordering::SeqCst);
    Json(json!({
        "batch_seq": 0,
        "status": "ok",
        "events": 1,
    }))
}

fn build_batch() -> scry_protocol::database_event::DatabaseEventBatch {
    let mut builder = BatchBuilder::new().source_id("producer-tls-test");
    let event = DatabaseEventBuilder::insert("public", "widgets")
        .position(1)
        .transaction_id(1)
        .columns(vec!["id".to_string()])
        .new_row(Row::new(vec![ColumnValue::from_pg_binary(
            TypeTag::Int32,
            23,
            0_i32.to_be_bytes().to_vec(),
        )]))
        .build();
    builder.add_event(event);
    match builder.finish() {
        Some(batch) => batch,
        None => scry_protocol::database_event::DatabaseEventBatch {
            events: Vec::new(),
            source_id: None,
            batch_seq: 0,
            relations: Vec::new(),
            control_directive: None,
            sequence_values: None,
            backfill_metadata: None,
        },
    }
}

#[tokio::test]
async fn producer_sends_batch_over_tls_to_https_endpoint() {
    // rustls needs a process-default crypto provider (idempotent install).
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 1. Generate a self-signed cert/key for "localhost" into a tempdir.
    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(e) => {
            assert!(false, "failed to create tempdir: {e}");
            return;
        }
    };
    let certified = match rcgen::generate_simple_self_signed(vec!["localhost".to_string()]) {
        Ok(c) => c,
        Err(e) => {
            assert!(false, "failed to generate self-signed cert: {e}");
            return;
        }
    };
    let cert_pem = certified.cert.pem();
    let key_pem = certified.key_pair.serialize_pem();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    if let Err(e) = std::fs::write(&cert_path, &cert_pem) {
        assert!(false, "failed to write cert: {e}");
        return;
    }
    if let Err(e) = std::fs::write(&key_path, &key_pem) {
        assert!(false, "failed to write key: {e}");
        return;
    }

    // 2. Bind an ephemeral loopback port for the mock TLS receiver.
    let std_listener = match StdTcpListener::bind("127.0.0.1:0") {
        Ok(l) => l,
        Err(e) => {
            assert!(false, "failed to bind listener: {e}");
            return;
        }
    };
    if let Err(e) = std_listener.set_nonblocking(true) {
        assert!(false, "failed to set nonblocking: {e}");
        return;
    }
    let port = match std_listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(e) => {
            assert!(false, "failed to get local addr: {e}");
            return;
        }
    };

    // 3. Stand up a minimal HTTP/2 TLS server that accepts POST /events/cdc/binary.
    let hits = HitCounter::default();
    let app = Router::new()
        .route("/events/cdc/binary", post(cdc_binary_handler))
        .with_state(hits.clone());

    let tls_config = match RustlsConfig::from_pem_file(&cert_path, &key_path).await {
        Ok(c) => c,
        Err(e) => {
            assert!(false, "failed to load TLS config: {e}");
            return;
        }
    };

    let handle = axum_server::Handle::new();
    let server_handle = handle.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum_server::from_tcp_rustls(std_listener, tls_config)
            .handle(server_handle)
            .serve(app.into_make_service())
            .await;
    });
    // Give the server a moment to start accepting connections.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // 4. Build a producer configured to trust only our self-signed CA and
    //    talk to the https:// endpoint.
    let config = ProducerConfig::new(&format!("https://localhost:{port}/events/cdc/binary"))
        .with_tls_ca_cert(&cert_path.to_string_lossy());

    let producer = match StreamProducer::new(config) {
        Ok(p) => p,
        Err(e) => {
            assert!(false, "failed to create producer: {e}");
            return;
        }
    };
    let mut stream = match producer.connect().await {
        Ok(s) => s,
        Err(e) => {
            assert!(false, "failed to connect producer stream: {e}");
            return;
        }
    };

    let batch = build_batch();
    let result = producer.send_batch(&mut stream, &batch).await;

    handle.shutdown();
    let _ = server_task.await;

    let ack = match result {
        Ok(ack) => ack,
        Err(e) => {
            assert!(false, "expected TLS send to succeed, got error: {e}");
            return;
        }
    };

    assert!(ack.is_ok(), "expected ack status ok, got: {:?}", ack);
    assert_eq!(
        hits.0.load(Ordering::SeqCst),
        1,
        "expected the mock TLS receiver to be hit exactly once"
    );
}
