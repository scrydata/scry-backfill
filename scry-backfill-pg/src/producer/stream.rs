//! HTTP/2 client for the test receiver.
//!
//! This module provides an HTTP client that sends `DatabaseEventBatch` payloads
//! to the test receiver. It uses HTTP/2 for connection reuse across multiple
//! batch submissions.

use bytes::Bytes;

#[cfg(test)]
use bytes::{BufMut, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Uri};
use hyper_rustls::{ConfigBuilderExt, HttpsConnector};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use scry_protocol::database_event::{serialize_batch, DatabaseEventBatch};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, warn};

/// Producer error types.
#[derive(Debug, Error)]
pub enum ProducerError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Send failed: {0}")]
    SendFailed(String),

    #[error("Serialization failed: {0}")]
    SerializationFailed(String),

    #[error("Server error: {0}")]
    ServerError(String),

    #[error("Invalid response: {0}")]
    InvalidResponse(String),

    #[error("Stream closed")]
    StreamClosed,

    #[error("Timeout")]
    Timeout,
}

/// Configuration for the producer.
#[derive(Debug, Clone)]
pub struct ProducerConfig {
    /// URL of the test receiver (e.g., "http://localhost:8080").
    pub url: String,

    /// Optional bearer token for authentication.
    pub auth_token: Option<String>,

    /// Optional shadow ID for routing events to a specific shadow instance.
    /// Used when sending events to scry-platform.
    pub shadow_id: Option<String>,

    /// Connection timeout in seconds.
    pub connect_timeout_secs: u64,

    /// Request timeout in seconds.
    pub request_timeout_secs: u64,

    /// Maximum number of retries on connection failure.
    pub max_retries: u32,

    /// Initial backoff duration for retries.
    pub initial_backoff_ms: u64,

    /// Maximum backoff duration for retries.
    pub max_backoff_ms: u64,

    /// Optional path to a PEM CA certificate to trust for TLS connections
    /// (e.g., a self-signed receiver cert). When unset, the platform's
    /// native root certificate store is used.
    pub tls_ca_cert_path: Option<String>,
}

impl ProducerConfig {
    /// Create a new producer config with default settings.
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_string(),
            auth_token: None,
            shadow_id: None,
            connect_timeout_secs: 30,
            request_timeout_secs: 60,
            max_retries: 3,
            initial_backoff_ms: 100,
            max_backoff_ms: 10_000,
            tls_ca_cert_path: None,
        }
    }

    /// Set the authentication token.
    pub fn with_auth_token(mut self, token: &str) -> Self {
        self.auth_token = Some(token.to_string());
        self
    }

    /// Set the authentication token from an optional value.
    pub fn with_auth_token_opt(mut self, token: Option<&str>) -> Self {
        self.auth_token = token.map(|t| t.to_string());
        self
    }

    /// Set the shadow ID for routing events.
    pub fn with_shadow_id(mut self, shadow_id: &str) -> Self {
        self.shadow_id = Some(shadow_id.to_string());
        self
    }

    /// Set the shadow ID from an optional value.
    pub fn with_shadow_id_opt(mut self, shadow_id: Option<&str>) -> Self {
        self.shadow_id = shadow_id.map(|s| s.to_string());
        self
    }

    /// Set the connect timeout.
    pub fn with_connect_timeout(mut self, secs: u64) -> Self {
        self.connect_timeout_secs = secs;
        self
    }

    /// Set the request timeout.
    pub fn with_request_timeout(mut self, secs: u64) -> Self {
        self.request_timeout_secs = secs;
        self
    }

    /// Set the max retries.
    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Set the path to a PEM CA certificate to trust for TLS connections.
    pub fn with_tls_ca_cert(mut self, path: &str) -> Self {
        self.tls_ca_cert_path = Some(path.to_string());
        self
    }
}

impl Default for ProducerConfig {
    fn default() -> Self {
        // Default URL includes full path for CDC binary endpoint
        Self::new("http://localhost:8080/events/cdc/binary")
    }
}

/// Acknowledgment from the server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchAck {
    pub batch_seq: u64,
    pub status: String,
    pub events: usize,
    #[serde(default)]
    pub error: Option<String>,
}

impl BatchAck {
    /// Check if the ack indicates success.
    pub fn is_ok(&self) -> bool {
        self.status == "ok"
    }
}

/// Frame header size (4 bytes big-endian length).
#[cfg(test)]
const FRAME_HEADER_SIZE: usize = 4;

/// Write a length-prefixed frame.
/// Utility function for creating frames for the streaming protocol.
#[cfg(test)]
pub fn write_frame(data: &[u8]) -> Bytes {
    let len = data.len() as u32;
    let mut frame = BytesMut::with_capacity(FRAME_HEADER_SIZE + data.len());
    frame.put_u32(len);
    frame.put_slice(data);
    frame.freeze()
}

/// Active stream handle for tracking stream state.
pub struct ProducerStream {
    /// Stream endpoint URI.
    uri: Uri,

    /// Authorization header value if any.
    auth_header: Option<String>,

    /// Shadow ID for routing events.
    shadow_id: Option<String>,

    /// Reference to the client.
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,

    /// Request timeout.
    timeout: Duration,

    /// Whether the stream is still active.
    active: bool,

    /// Number of batches sent.
    batches_sent: u64,
}

impl ProducerStream {
    /// Check if the stream is still active.
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Get the number of batches sent.
    pub fn batches_sent(&self) -> u64 {
        self.batches_sent
    }

    /// Mark the stream as closed.
    fn mark_closed(&mut self) {
        self.active = false;
    }
}

/// HTTP/2 producer client.
///
/// This producer sends batches to the test receiver using HTTP/2, which
/// provides connection reuse across multiple requests.
pub struct StreamProducer {
    config: Arc<ProducerConfig>,
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
}

impl StreamProducer {
    /// Create a new stream producer.
    ///
    /// The connector supports both `http://` (h2c, for back-compat with
    /// existing plaintext deployments) and `https://` (real TLS) endpoints.
    /// When `config.tls_ca_cert_path` is set, only that PEM CA is trusted
    /// (useful for self-signed receiver certs); otherwise the platform's
    /// native root certificate store is used.
    pub fn new(config: ProducerConfig) -> Result<Self, ProducerError> {
        let connector = Self::build_connector(config.tls_ca_cert_path.as_deref())?;

        // Build the HTTP/2 client with connection pooling
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .pool_max_idle_per_host(4)
            .build(connector);

        Ok(Self {
            config: Arc::new(config),
            client,
        })
    }

    /// Build the HTTPS-capable connector, optionally pinned to a single CA.
    ///
    /// Both branches construct the `rustls::ClientConfig` with an explicit
    /// `CryptoProvider` (`builder_with_provider`) rather than the bare
    /// `ClientConfig::builder()`, which panics if no process-default
    /// `CryptoProvider` has been installed. Using the explicit-provider form
    /// means this `pub` API never depends on global installation state (see
    /// `main.rs`'s `install_default()` call, which remains as defensive
    /// belt-and-suspenders but is not relied upon here).
    fn build_connector(
        tls_ca_cert_path: Option<&str>,
    ) -> Result<HttpsConnector<HttpConnector>, ProducerError> {
        let builder = hyper_rustls::HttpsConnectorBuilder::new();
        let provider = Arc::new(rustls::crypto::ring::default_provider());

        let connector = if let Some(path) = tls_ca_cert_path {
            let pem = std::fs::read(path).map_err(|e| {
                ProducerError::ConnectionFailed(format!(
                    "Failed to read TLS CA cert '{}': {}",
                    path, e
                ))
            })?;
            let mut reader = std::io::BufReader::new(pem.as_slice());
            let certs = rustls_pemfile::certs(&mut reader)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    ProducerError::ConnectionFailed(format!(
                        "Failed to parse TLS CA cert '{}': {}",
                        path, e
                    ))
                })?;

            let mut roots = rustls::RootCertStore::empty();
            for cert in certs {
                roots.add(cert).map_err(|e| {
                    ProducerError::ConnectionFailed(format!(
                        "Failed to add TLS CA cert '{}' to root store: {}",
                        path, e
                    ))
                })?;
            }

            if roots.is_empty() {
                return Err(ProducerError::ConnectionFailed(format!(
                    "no valid PEM certificates found in CA file: {}",
                    path
                )));
            }

            let tls_config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| ProducerError::ConnectionFailed(format!("TLS config error: {}", e)))?
                .with_root_certificates(roots)
                .with_no_client_auth();

            builder
                .with_tls_config(tls_config)
                .https_or_http()
                .enable_http2()
                .build()
        } else {
            let tls_config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| ProducerError::ConnectionFailed(format!("TLS config error: {}", e)))?
                .with_native_roots()
                .map_err(|e| {
                    ProducerError::ConnectionFailed(format!(
                        "Failed to load native TLS root certificates: {}",
                        e
                    ))
                })?
                .with_no_client_auth();

            builder
                .with_tls_config(tls_config)
                .https_or_http()
                .enable_http2()
                .build()
        };

        Ok(connector)
    }

    /// Create a stream handle for sending batches.
    ///
    /// The stream uses the endpoint URL as configured (should include full path).
    /// HTTP/2 connection reuse makes sequential calls efficient.
    pub async fn connect(&self) -> Result<ProducerStream, ProducerError> {
        // Use the URL as-is - it should be the full endpoint URL including path
        // e.g., "http://scry-platform:8080/events/cdc/binary"
        let uri: Uri = self
            .config
            .url
            .parse()
            .map_err(|e| ProducerError::ConnectionFailed(format!("Invalid URL: {}", e)))?;

        let auth_header = self
            .config
            .auth_token
            .as_ref()
            .map(|t| format!("Bearer {}", t));
        let shadow_id = self.config.shadow_id.clone();

        debug!(url = %uri, shadow_id = ?shadow_id, "Created producer stream");

        Ok(ProducerStream {
            uri,
            auth_header,
            shadow_id,
            client: self.client.clone(),
            timeout: Duration::from_secs(self.config.request_timeout_secs),
            active: true,
            batches_sent: 0,
        })
    }

    /// Send a batch to the given URI endpoint.
    ///
    /// Common implementation for both CDC and DDL batch sending. The `label`
    /// parameter is used in error messages and log output (e.g., "Batch" or
    /// "DDL batch").
    async fn send_to_endpoint(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
        uri: Uri,
        label: &str,
    ) -> Result<BatchAck, ProducerError> {
        if !stream.is_active() {
            return Err(ProducerError::StreamClosed);
        }

        // Serialize the batch
        let data = serialize_batch(batch).map_err(|e| {
            ProducerError::SerializationFailed(format!("Failed to serialize {}: {}", label, e))
        })?;

        // Build the request
        let mut request_builder = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header("content-type", "application/x-scry-batch");

        // Add auth header if configured
        if let Some(auth) = &stream.auth_header {
            request_builder = request_builder.header("authorization", auth.as_str());
        }

        // Add shadow ID header for routing to scry-platform
        if let Some(shadow_id) = &stream.shadow_id {
            request_builder = request_builder.header("x-shadow-id", shadow_id.as_str());
        }

        let request = request_builder
            .body(Full::new(Bytes::from(data)))
            .map_err(|e| {
                ProducerError::ConnectionFailed(format!("Failed to build {} request: {}", label, e))
            })?;

        // Send the request with timeout
        let response = tokio::time::timeout(stream.timeout, stream.client.request(request))
            .await
            .map_err(|_| ProducerError::Timeout)?
            .map_err(|e| {
                stream.mark_closed();
                ProducerError::ConnectionFailed(e.to_string())
            })?;

        let status = response.status();
        if !status.is_success() {
            // Try to read error body
            let body_result = response.into_body().collect().await;
            let error_msg = if let Ok(body) = body_result {
                String::from_utf8_lossy(&body.to_bytes()).to_string()
            } else {
                format!("Status: {}", status)
            };

            if status.as_u16() == 401 || status.as_u16() == 403 {
                stream.mark_closed();
            }

            return Err(ProducerError::ServerError(error_msg));
        }

        // Parse the response body
        let body = response.into_body().collect().await.map_err(|e| {
            ProducerError::InvalidResponse(format!("Failed to read {} response body: {}", label, e))
        })?;
        let body_bytes = body.to_bytes();

        let ack = serde_json::from_slice::<BatchAck>(&body_bytes).map_err(|e| {
            ProducerError::InvalidResponse(format!("Failed to parse {} response: {}", label, e))
        })?;

        stream.batches_sent += 1;

        // Log warnings if any
        if let Some(ref error) = ack.error {
            warn!(batch_seq = ack.batch_seq, error = %error, "{} had warnings", label);
        }

        debug!(
            batch_seq = ack.batch_seq,
            events = ack.events,
            total_sent = stream.batches_sent,
            "{} sent successfully",
            label
        );

        Ok(ack)
    }

    /// Send a batch over the stream and wait for acknowledgment.
    pub async fn send_batch(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
    ) -> Result<BatchAck, ProducerError> {
        let uri = stream.uri.clone();
        self.send_to_endpoint(stream, batch, uri, "Batch").await
    }

    /// Send a batch with retry, using the given URI and label for the send operation.
    ///
    /// Common retry loop for both CDC and DDL batch sending.
    async fn send_with_retry_inner(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
        uri: Uri,
        label: &str,
    ) -> Result<BatchAck, ProducerError> {
        let mut last_error = None;
        let mut backoff_ms = self.config.initial_backoff_ms;

        for attempt in 0..=self.config.max_retries {
            match self
                .send_to_endpoint(stream, batch, uri.clone(), label)
                .await
            {
                Ok(ack) => return Ok(ack),
                Err(e) => {
                    // Check if retryable
                    let is_retryable = matches!(
                        &e,
                        ProducerError::Timeout | ProducerError::ConnectionFailed(_)
                    );

                    if !is_retryable || attempt >= self.config.max_retries {
                        return Err(e);
                    }

                    warn!(
                        attempt = attempt + 1,
                        max_retries = self.config.max_retries,
                        backoff_ms = backoff_ms,
                        error = %e,
                        "Retrying {} send", label
                    );

                    // Wait before retry
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;

                    // Exponential backoff
                    backoff_ms = (backoff_ms * 2).min(self.config.max_backoff_ms);

                    // Reconnect if stream was closed
                    if !stream.is_active() {
                        *stream = self.connect().await?;
                    }

                    last_error = Some(e);
                }
            }
        }

        Err(last_error.unwrap_or(ProducerError::SendFailed(
            "Max retries exceeded".to_string(),
        )))
    }

    /// Send a batch with automatic retry on transient failures.
    pub async fn send_batch_with_retry(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
    ) -> Result<BatchAck, ProducerError> {
        let uri = stream.uri.clone();
        self.send_with_retry_inner(stream, batch, uri, "batch")
            .await
    }

    /// Close the stream gracefully.
    pub async fn close(&self, _stream: ProducerStream) -> Result<(), ProducerError> {
        // Nothing to do for HTTP - connections are pooled
        Ok(())
    }

    /// Send a single batch directly without stream handle.
    ///
    /// Convenience method for simple use cases.
    pub async fn send_single(&self, batch: &DatabaseEventBatch) -> Result<BatchAck, ProducerError> {
        let mut stream = self.connect().await?;
        let result = self.send_batch(&mut stream, batch).await;
        let _ = self.close(stream).await;
        result
    }

    /// Send a DDL batch to the dedicated DDL endpoint.
    ///
    /// This method sends batches to `/events/ddl/binary` instead of the default
    /// CDC endpoint. Used for DDL statements during the schema extraction phase.
    ///
    /// The DDL endpoint uses the `X-Shadow-Id` header for routing.
    pub async fn send_ddl_batch(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
    ) -> Result<BatchAck, ProducerError> {
        let ddl_uri = self.build_ddl_uri(&stream.uri)?;
        self.send_to_endpoint(stream, batch, ddl_uri, "DDL batch")
            .await
    }

    /// Build the DDL endpoint URI from the base URI.
    ///
    /// Replaces the path component with `/events/ddl/binary`.
    fn build_ddl_uri(&self, base_uri: &Uri) -> Result<Uri, ProducerError> {
        let authority = base_uri.authority().ok_or_else(|| {
            ProducerError::ConnectionFailed("Missing authority in URI".to_string())
        })?;

        let scheme = base_uri.scheme_str().unwrap_or("http");

        let ddl_uri_str = format!("{}://{}/events/ddl/binary", scheme, authority);

        ddl_uri_str
            .parse()
            .map_err(|e| ProducerError::ConnectionFailed(format!("Failed to build DDL URI: {}", e)))
    }

    /// Send a DDL batch with automatic retry on transient failures.
    pub async fn send_ddl_batch_with_retry(
        &self,
        stream: &mut ProducerStream,
        batch: &DatabaseEventBatch,
    ) -> Result<BatchAck, ProducerError> {
        let ddl_uri = self.build_ddl_uri(&stream.uri)?;
        self.send_with_retry_inner(stream, batch, ddl_uri, "DDL batch")
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_producer_config_default() {
        let config = ProducerConfig::default();
        assert_eq!(config.url, "http://localhost:8080/events/cdc/binary");
        assert!(config.auth_token.is_none());
    }

    #[test]
    fn test_producer_config_with_auth() {
        let config = ProducerConfig::new("http://example.com")
            .with_auth_token("secret")
            .with_connect_timeout(60);

        assert_eq!(config.url, "http://example.com");
        assert_eq!(config.auth_token, Some("secret".to_string()));
        assert_eq!(config.connect_timeout_secs, 60);
    }

    #[test]
    fn test_write_frame() {
        let data = b"hello world";
        let frame = write_frame(data);

        assert_eq!(frame.len(), 4 + data.len());
        // Check big-endian length
        assert_eq!(&frame[0..4], &(data.len() as u32).to_be_bytes());
        assert_eq!(&frame[4..], data);
    }

    #[test]
    fn test_batch_ack_is_ok() {
        let ack = BatchAck {
            batch_seq: 42,
            status: "ok".to_string(),
            events: 100,
            error: None,
        };
        assert!(ack.is_ok());

        let error_ack = BatchAck {
            batch_seq: 42,
            status: "error".to_string(),
            events: 0,
            error: Some("test error".to_string()),
        };
        assert!(!error_ack.is_ok());
    }

    #[test]
    fn test_producer_error_display() {
        let err = ProducerError::ConnectionFailed("test".to_string());
        assert_eq!(err.to_string(), "Connection failed: test");

        let err = ProducerError::Timeout;
        assert_eq!(err.to_string(), "Timeout");
    }
}
