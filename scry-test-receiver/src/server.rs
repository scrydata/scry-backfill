//! HTTP server for the test receiver.

use crate::auth::{auth_middleware, AuthState};
use crate::config::ReceiverConfig;
use crate::error::ReceiverError;
use crate::handlers::{self, HandlerState};
use crate::metadata_store::MetadataStore;
use crate::metrics::ReceiverMetrics;
use crate::parquet_writer::ParquetWriterPool;
use crate::stream_handler::{self, StreamState};
use crate::verification::Verifier;
use axum::{
    middleware,
    routing::{get, post},
    Router,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower_http::limit::RequestBodyLimitLayer;
use tracing::info;

/// Test receiver server.
pub struct TestReceiverServer {
    config: ReceiverConfig,
    metadata_store: Arc<MetadataStore>,
    metrics: Arc<ReceiverMetrics>,
    writer_pool: Arc<ParquetWriterPool>,
    verifier: Arc<Verifier>,
}

impl TestReceiverServer {
    /// Create a new test receiver server.
    pub fn new(config: ReceiverConfig) -> Result<Self, ReceiverError> {
        // Validate config
        config.validate().map_err(|e| ReceiverError::ConfigError(e.to_string()))?;

        // Create metadata store
        let metadata_store = Arc::new(MetadataStore::new(&config.metadata_db_path)?);

        // Create metrics
        let metrics = Arc::new(ReceiverMetrics::new());

        // Create writer pool
        let writer_pool = Arc::new(ParquetWriterPool::new(
            config.clone(),
            metadata_store.clone(),
            metrics.clone(),
        ));

        // Create verifier
        let verifier = Arc::new(Verifier::new(
            metadata_store.clone(),
            metrics.clone(),
            config.enable_checksums,
            config.enable_sequence_validation,
            config.enable_schema_detection,
        ));

        // Initialize verifier from persisted state
        verifier.initialize_from_store()?;

        Ok(Self {
            config,
            metadata_store,
            metrics,
            writer_pool,
            verifier,
        })
    }

    /// Get a reference to the metrics.
    pub fn metrics(&self) -> Arc<ReceiverMetrics> {
        self.metrics.clone()
    }

    /// Run the server until shutdown signal is received.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<(), ReceiverError> {
        let addr: SocketAddr = self.config.listen_address.parse().map_err(|e| {
            ReceiverError::ConfigError(format!("Invalid listen address: {}", e))
        })?;

        // Create auth state
        let auth_state = Arc::new(AuthState::new(self.config.auth_token.clone()));

        // Create handler state
        let handler_state = Arc::new(HandlerState {
            writer_pool: self.writer_pool.clone(),
            verifier: self.verifier.clone(),
            metadata_store: self.metadata_store.clone(),
            metrics: self.metrics.clone(),
        });

        // Create stream state
        let stream_state = Arc::new(StreamState {
            writer_pool: self.writer_pool.clone(),
            verifier: self.verifier.clone(),
            metrics: self.metrics.clone(),
        });

        // Build router
        let app = Router::new()
            // Streaming endpoint
            .route("/stream", post(stream_handler::stream_handler))
            .with_state(stream_state)
            // Single-batch and status endpoints
            .route("/events", post(handlers::receive_events))
            .route("/health", get(handlers::health_handler))
            .route("/metrics", get(handlers::metrics_handler))
            .route("/status", get(handlers::status_handler))
            .with_state(handler_state)
            // Middleware
            .layer(middleware::from_fn_with_state(
                auth_state,
                auth_middleware,
            ))
            .layer(RequestBodyLimitLayer::new(self.config.max_body_size as usize));

        // Bind listener
        let listener = TcpListener::bind(addr).await.map_err(|e| {
            ReceiverError::ConfigError(format!("Failed to bind to {}: {}", addr, e))
        })?;

        info!(
            address = %addr,
            auth_enabled = self.config.auth_token.is_some(),
            output_dir = %self.config.output_dir,
            "Test receiver server listening"
        );

        // Run server
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|&v| v).await;
                info!("Test receiver server shutting down");
            })
            .await
            .map_err(|e| ReceiverError::Internal(format!("Server error: {}", e)))?;

        // Flush all writers
        info!("Flushing writer pool");
        self.writer_pool.flush_all().await?;
        self.writer_pool.shutdown().await;

        info!("Test receiver server stopped");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_server_creation() {
        let temp = tempdir().expect("should create temp dir");
        let output_dir = temp.path().join("parquet");
        let metadata_db = temp.path().join("metadata.sqlite");

        let config = ReceiverConfig {
            listen_address: "127.0.0.1:0".to_string(),
            output_dir: output_dir.to_str().unwrap().to_string(),
            metadata_db_path: metadata_db.to_str().unwrap().to_string(),
            ..Default::default()
        };

        let server = TestReceiverServer::new(config);
        assert!(server.is_ok());
    }

    #[test]
    fn test_server_invalid_address() {
        let temp = tempdir().expect("should create temp dir");

        let config = ReceiverConfig {
            listen_address: "invalid-address".to_string(),
            output_dir: temp.path().to_str().unwrap().to_string(),
            metadata_db_path: temp.path().join("metadata.sqlite").to_str().unwrap().to_string(),
            ..Default::default()
        };

        let server = TestReceiverServer::new(config);
        assert!(server.is_err());
    }
}
