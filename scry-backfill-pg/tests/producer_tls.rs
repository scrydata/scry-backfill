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
async fn producer_sends_batch_over_tls_to_https_endpoint() -> anyhow::Result<()> {
    // rustls needs a process-default crypto provider (idempotent install).
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 1. Generate a self-signed cert/key for "localhost" into a tempdir.
    let dir = tempfile::tempdir().map_err(|e| anyhow::anyhow!("failed to create tempdir: {e}"))?;
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .map_err(|e| anyhow::anyhow!("failed to generate self-signed cert: {e}"))?;
    let cert_pem = certified.cert.pem();
    let key_pem = certified.key_pair.serialize_pem();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, &cert_pem)
        .map_err(|e| anyhow::anyhow!("failed to write cert: {e}"))?;
    std::fs::write(&key_path, &key_pem).map_err(|e| anyhow::anyhow!("failed to write key: {e}"))?;

    // 2. Bind an ephemeral loopback port for the mock TLS receiver.
    let std_listener = StdTcpListener::bind("127.0.0.1:0")
        .map_err(|e| anyhow::anyhow!("failed to bind listener: {e}"))?;
    std_listener
        .set_nonblocking(true)
        .map_err(|e| anyhow::anyhow!("failed to set nonblocking: {e}"))?;
    let port = std_listener
        .local_addr()
        .map_err(|e| anyhow::anyhow!("failed to get local addr: {e}"))?
        .port();

    // 3. Stand up a minimal HTTP/2 TLS server that accepts POST /events/cdc/binary.
    let hits = HitCounter::default();
    let app = Router::new()
        .route("/events/cdc/binary", post(cdc_binary_handler))
        .with_state(hits.clone());

    let tls_config = RustlsConfig::from_pem_file(&cert_path, &key_path)
        .await
        .map_err(|e| anyhow::anyhow!("failed to load TLS config: {e}"))?;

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

    let producer = StreamProducer::new(config)
        .map_err(|e| anyhow::anyhow!("failed to create producer: {e}"))?;
    let mut stream = producer
        .connect()
        .await
        .map_err(|e| anyhow::anyhow!("failed to connect producer stream: {e}"))?;

    let batch = build_batch();
    let result = producer.send_batch(&mut stream, &batch).await;

    handle.shutdown();
    let _ = server_task.await;

    let ack =
        result.map_err(|e| anyhow::anyhow!("expected TLS send to succeed, got error: {e}"))?;

    assert!(ack.is_ok(), "expected ack status ok, got: {:?}", ack);
    assert_eq!(
        hits.0.load(Ordering::SeqCst),
        1,
        "expected the mock TLS receiver to be hit exactly once"
    );

    Ok(())
}
