//! HTTP handlers for the test receiver.

use crate::error::ReceiverError;
use crate::metadata_store::MetadataStore;
use crate::metrics::{format_prometheus, ReceiverMetrics};
use crate::parquet_writer::ParquetWriterPool;
use crate::verification::Verifier;
use axum::{
    body::Bytes,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use scry_protocol::database_event::read_batch;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error};

/// Shared state for handlers.
pub struct HandlerState {
    pub writer_pool: Arc<ParquetWriterPool>,
    pub verifier: Arc<Verifier>,
    pub metadata_store: Arc<MetadataStore>,
    pub metrics: Arc<ReceiverMetrics>,
}

/// Response for single-batch endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchResponse {
    pub accepted: bool,
    pub events: usize,
    pub batch_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// POST /events - Single batch endpoint (fallback for simple testing).
pub async fn receive_events(
    State(state): State<Arc<HandlerState>>,
    body: Bytes,
) -> Result<Response, ReceiverError> {
    let start = Instant::now();

    // Deserialize the batch
    let batch = read_batch(&body).map_err(|e| {
        state.metrics.inc_deserialization_error();
        ReceiverError::DeserializationFailed(e.to_string())
    })?;

    let batch_seq = batch.batch_seq;
    let event_count = batch.events.len();
    let bytes = body.len() as u64;

    debug!(
        batch_seq = batch_seq,
        events = event_count,
        bytes = bytes,
        "Received single batch"
    );

    // Verify the batch
    let (checksums, warnings) = state.verifier.verify_batch(&batch);

    let warning_messages: Vec<String> = warnings
        .iter()
        .map(|w| w.to_json())
        .collect();

    // Write to Parquet
    state.writer_pool.write_batch(&batch, checksums).await?;

    // Record metrics
    state.metrics.record_request(start.elapsed(), event_count, bytes, false);

    let response = BatchResponse {
        accepted: true,
        events: event_count,
        batch_seq,
        error: None,
        warnings: warning_messages,
    };

    Ok((StatusCode::OK, Json(response)).into_response())
}

/// GET /health - Health check endpoint.
pub async fn health_handler(State(state): State<Arc<HandlerState>>) -> Response {
    let snap = state.metrics.snapshot();

    // Basic health check - could be enhanced with more checks
    let status = if snap.write_errors > 0 && snap.write_errors > snap.parquet_files_written / 10 {
        "degraded"
    } else {
        "ok"
    };

    let response = serde_json::json!({
        "status": status,
        "active_streams": snap.active_streams,
        "events_received": snap.events_received,
        "batches_received": snap.batches_received,
    });

    (
        StatusCode::OK,
        [("content-type", "application/json")],
        response.to_string(),
    )
        .into_response()
}

/// GET /metrics - Prometheus metrics endpoint.
pub async fn metrics_handler(State(state): State<Arc<HandlerState>>) -> Response {
    let snap = state.metrics.snapshot();
    let output = format_prometheus(&snap);

    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        output,
    )
        .into_response()
}

/// Status response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusResponse {
    pub sources: Vec<SourceStatus>,
    pub total_events: u64,
    pub total_bytes: u64,
    pub active_streams: u64,
    pub parquet_files: u64,
    pub verification_warnings: u64,
}

/// Status for a single source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceStatus {
    pub source_id: String,
    pub last_batch_seq: u64,
    pub total_events: u64,
    pub total_bytes: u64,
    pub first_seen_at: String,
    pub last_updated_at: String,
    pub schema_versions: usize,
    pub recent_warnings: usize,
}

/// GET /status - Detailed status endpoint.
pub async fn status_handler(State(state): State<Arc<HandlerState>>) -> Response {
    let snap = state.metrics.snapshot();

    // Get sequence states from metadata store
    let sequence_states = match state.metadata_store.get_all_sequence_states() {
        Ok(states) => states,
        Err(e) => {
            error!(error = %e, "Failed to get sequence states");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to get status"})),
            )
                .into_response();
        }
    };

    let mut sources = Vec::new();
    for seq_state in sequence_states {
        // Get schema versions for this source (simplified - just count unique tables)
        let schema_versions = state
            .metadata_store
            .get_schema_versions(&seq_state.source_id, "%", "%")
            .map(|v| v.len())
            .unwrap_or(0);

        // Get recent warnings count
        let recent_warnings = state
            .metadata_store
            .get_recent_warnings(&seq_state.source_id, 100)
            .map(|v| v.len())
            .unwrap_or(0);

        sources.push(SourceStatus {
            source_id: seq_state.source_id,
            last_batch_seq: seq_state.last_batch_seq,
            total_events: seq_state.total_events,
            total_bytes: seq_state.total_bytes,
            first_seen_at: seq_state.first_seen_at,
            last_updated_at: seq_state.last_updated_at,
            schema_versions,
            recent_warnings,
        });
    }

    let response = StatusResponse {
        sources,
        total_events: snap.events_received,
        total_bytes: snap.bytes_received,
        active_streams: snap.active_streams,
        parquet_files: snap.parquet_files_written,
        verification_warnings: snap.verification_warnings,
    };

    (StatusCode::OK, Json(response)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_response_serialization() {
        let response = BatchResponse {
            accepted: true,
            events: 100,
            batch_seq: 42,
            error: None,
            warnings: vec![],
        };

        let json = serde_json::to_string(&response).expect("should serialize");
        assert!(json.contains("\"accepted\":true"));
        assert!(json.contains("\"events\":100"));
        assert!(!json.contains("error")); // Should skip None
        assert!(!json.contains("warnings")); // Should skip empty vec
    }

    #[test]
    fn test_batch_response_with_warnings() {
        let response = BatchResponse {
            accepted: true,
            events: 100,
            batch_seq: 42,
            error: None,
            warnings: vec!["warning1".to_string(), "warning2".to_string()],
        };

        let json = serde_json::to_string(&response).expect("should serialize");
        assert!(json.contains("warnings"));
        assert!(json.contains("warning1"));
    }

    #[test]
    fn test_status_response_serialization() {
        let response = StatusResponse {
            sources: vec![SourceStatus {
                source_id: "test".to_string(),
                last_batch_seq: 42,
                total_events: 1000,
                total_bytes: 50000,
                first_seen_at: "2024-01-01".to_string(),
                last_updated_at: "2024-01-02".to_string(),
                schema_versions: 2,
                recent_warnings: 1,
            }],
            total_events: 1000,
            total_bytes: 50000,
            active_streams: 1,
            parquet_files: 5,
            verification_warnings: 1,
        };

        let json = serde_json::to_string(&response).expect("should serialize");
        assert!(json.contains("\"source_id\":\"test\""));
        assert!(json.contains("\"last_batch_seq\":42"));
    }
}
