//! HTTP/2 streaming handler for receiving batches over long-lived connections.

use crate::error::ReceiverError;
use crate::metrics::ReceiverMetrics;
use crate::parquet_writer::ParquetWriterPool;
use crate::verification::Verifier;
use axum::{
    body::Body,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use bytes::{Buf, BytesMut};
use futures::StreamExt;
use scry_protocol::database_event::read_batch;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, info, warn};

/// Shared state for the stream handler.
pub struct StreamState {
    pub writer_pool: Arc<ParquetWriterPool>,
    pub verifier: Arc<Verifier>,
    pub metrics: Arc<ReceiverMetrics>,
}

/// Acknowledgment sent back to the client after processing a batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchAck {
    pub batch_seq: u64,
    pub status: String,
    pub events: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl BatchAck {
    fn ok(batch_seq: u64, events: usize) -> Self {
        Self {
            batch_seq,
            status: "ok".to_string(),
            events,
            error: None,
        }
    }

    fn error(batch_seq: u64, message: String) -> Self {
        Self {
            batch_seq,
            status: "error".to_string(),
            events: 0,
            error: Some(message),
        }
    }

    fn to_json_line(&self) -> String {
        let mut json = serde_json::to_string(self).unwrap_or_default();
        json.push('\n');
        json
    }
}

/// Frame format constants.
const FRAME_HEADER_SIZE: usize = 4; // 4-byte big-endian length prefix
const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024; // 64 MB max frame size

/// Read a length-prefixed frame from the buffer.
fn read_frame(buffer: &mut BytesMut) -> Option<Vec<u8>> {
    if buffer.len() < FRAME_HEADER_SIZE {
        return None;
    }

    // Peek at the length
    let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;

    if length > MAX_FRAME_SIZE {
        // Frame too large, consume the header and return error
        buffer.advance(FRAME_HEADER_SIZE);
        return None;
    }

    if buffer.len() < FRAME_HEADER_SIZE + length {
        return None; // Not enough data yet
    }

    // Consume the header
    buffer.advance(FRAME_HEADER_SIZE);

    // Extract the frame data
    let data = buffer.split_to(length).to_vec();
    Some(data)
}

/// HTTP/2 streaming endpoint handler.
///
/// Accepts POST requests with `Content-Type: application/x-scry-stream`.
/// The body contains length-prefixed FlexBuffer frames.
/// Responses are JSON-line acks for each batch.
pub async fn stream_handler(
    State(state): State<Arc<StreamState>>,
    body: Body,
) -> Response {
    info!("Stream connection opened");
    state.metrics.inc_active_streams();

    let result = handle_stream(state.clone(), body).await;

    state.metrics.dec_active_streams();

    match result {
        Ok(response) => response,
        Err(e) => {
            error!(error = %e, "Stream handler error");
            e.into_response()
        }
    }
}

async fn handle_stream(
    state: Arc<StreamState>,
    body: Body,
) -> Result<Response, ReceiverError> {
    // Convert body to stream
    let mut body_stream = body.into_data_stream();
    let mut buffer = BytesMut::with_capacity(1024 * 1024); // 1 MB initial buffer

    // Response body - we'll stream acks back
    let (tx, rx) = tokio::sync::mpsc::channel::<String>(100);

    // Spawn background task to process frames
    let state_clone = state.clone();
    tokio::spawn(async move {
        let mut batch_count = 0u64;

        while let Some(chunk_result) = body_stream.next().await {
            match chunk_result {
                Ok(chunk) => {
                    buffer.extend_from_slice(&chunk);

                    // Process all complete frames in buffer
                    while let Some(frame_data) = read_frame(&mut buffer) {
                        let start = Instant::now();

                        let ack = process_frame(&state_clone, &frame_data, batch_count).await;

                        let elapsed = start.elapsed();
                        let events = ack.events;
                        let bytes = frame_data.len() as u64;

                        state_clone.metrics.record_request(elapsed, events, bytes, true);

                        if tx.send(ack.to_json_line()).await.is_err() {
                            warn!("Client disconnected, stopping stream processing");
                            return;
                        }

                        batch_count += 1;
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error reading from stream");
                    let ack = BatchAck::error(batch_count, format!("Read error: {}", e));
                    let _ = tx.send(ack.to_json_line()).await;
                    return;
                }
            }
        }

        info!(batches = batch_count, "Stream completed");
    });

    // Create response body from ack channel
    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok::<_, std::convert::Infallible>));

    Ok((
        StatusCode::OK,
        [
            ("content-type", "application/x-ndjson"),
            ("transfer-encoding", "chunked"),
        ],
        body,
    )
        .into_response())
}

async fn process_frame(
    state: &StreamState,
    frame_data: &[u8],
    _frame_index: u64,
) -> BatchAck {
    // Deserialize the batch
    let batch = match read_batch(frame_data) {
        Ok(batch) => batch,
        Err(e) => {
            state.metrics.inc_deserialization_error();
            return BatchAck::error(0, format!("Deserialization failed: {}", e));
        }
    };

    let batch_seq = batch.batch_seq;
    let event_count = batch.events.len();

    debug!(
        batch_seq = batch_seq,
        events = event_count,
        "Processing batch"
    );

    // Verify the batch
    let (checksums, warnings) = state.verifier.verify_batch(&batch);

    if !warnings.is_empty() {
        debug!(
            batch_seq = batch_seq,
            warnings = warnings.len(),
            "Verification produced warnings"
        );
    }

    // Write to Parquet
    match state.writer_pool.write_batch(&batch, checksums).await {
        Ok(_) => BatchAck::ok(batch_seq, event_count),
        Err(e) => {
            state.metrics.inc_write_error();
            BatchAck::error(batch_seq, format!("Write failed: {}", e))
        }
    }
}

/// Write a length-prefixed frame to a buffer.
pub fn write_frame(data: &[u8]) -> Vec<u8> {
    let len = data.len() as u32;
    let mut frame = Vec::with_capacity(FRAME_HEADER_SIZE + data.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(data);
    frame
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_frame_complete() {
        let data = b"hello world";
        let mut buffer = BytesMut::new();

        // Write frame
        buffer.extend_from_slice(&(data.len() as u32).to_be_bytes());
        buffer.extend_from_slice(data);

        let frame = read_frame(&mut buffer);
        assert_eq!(frame, Some(data.to_vec()));
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_read_frame_incomplete_header() {
        let mut buffer = BytesMut::new();
        buffer.extend_from_slice(&[0, 0]); // Only 2 bytes

        let frame = read_frame(&mut buffer);
        assert!(frame.is_none());
        assert_eq!(buffer.len(), 2); // Buffer unchanged
    }

    #[test]
    fn test_read_frame_incomplete_data() {
        let mut buffer = BytesMut::new();
        buffer.extend_from_slice(&10u32.to_be_bytes()); // Expecting 10 bytes
        buffer.extend_from_slice(b"hello"); // Only 5 bytes

        let frame = read_frame(&mut buffer);
        assert!(frame.is_none());
        assert_eq!(buffer.len(), 4 + 5); // Buffer unchanged
    }

    #[test]
    fn test_read_frame_multiple() {
        let data1 = b"first";
        let data2 = b"second";
        let mut buffer = BytesMut::new();

        // Write two frames
        buffer.extend_from_slice(&(data1.len() as u32).to_be_bytes());
        buffer.extend_from_slice(data1);
        buffer.extend_from_slice(&(data2.len() as u32).to_be_bytes());
        buffer.extend_from_slice(data2);

        let frame1 = read_frame(&mut buffer);
        assert_eq!(frame1, Some(data1.to_vec()));

        let frame2 = read_frame(&mut buffer);
        assert_eq!(frame2, Some(data2.to_vec()));

        assert!(buffer.is_empty());
    }

    #[test]
    fn test_write_frame() {
        let data = b"test data";
        let frame = write_frame(data);

        assert_eq!(frame.len(), 4 + data.len());
        assert_eq!(&frame[0..4], &(data.len() as u32).to_be_bytes());
        assert_eq!(&frame[4..], data);
    }

    #[test]
    fn test_batch_ack_ok() {
        let ack = BatchAck::ok(42, 100);
        assert_eq!(ack.batch_seq, 42);
        assert_eq!(ack.status, "ok");
        assert_eq!(ack.events, 100);
        assert!(ack.error.is_none());
    }

    #[test]
    fn test_batch_ack_error() {
        let ack = BatchAck::error(42, "test error".to_string());
        assert_eq!(ack.status, "error");
        assert_eq!(ack.error, Some("test error".to_string()));
    }

    #[test]
    fn test_batch_ack_json() {
        let ack = BatchAck::ok(42, 100);
        let json = ack.to_json_line();
        assert!(json.contains("\"batch_seq\":42"));
        assert!(json.contains("\"status\":\"ok\""));
        assert!(json.ends_with('\n'));
    }
}
