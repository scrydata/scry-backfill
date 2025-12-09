//! Error types for the test receiver.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use thiserror::Error;

/// Errors that can occur in the test receiver.
#[derive(Error, Debug)]
pub enum ReceiverError {
    /// Authentication failed.
    #[error("Authentication failed: {0}")]
    AuthenticationFailed(String),

    /// Deserialization of FlexBuffer payload failed.
    #[error("Failed to deserialize payload: {0}")]
    DeserializationFailed(String),

    /// Verification error (sequence gap, duplicate, etc.).
    #[error("Verification error: {0}")]
    VerificationFailed(String),

    /// Parquet write error.
    #[error("Parquet write error: {0}")]
    ParquetWriteFailed(String),

    /// SQLite metadata store error.
    #[error("Metadata store error: {0}")]
    MetadataStoreFailed(String),

    /// Invalid frame format in streaming.
    #[error("Invalid frame: {0}")]
    InvalidFrame(String),

    /// Stream ended unexpectedly.
    #[error("Stream ended unexpectedly: {0}")]
    StreamEnded(String),

    /// Configuration error.
    #[error("Configuration error: {0}")]
    ConfigError(String),

    /// Internal server error.
    #[error("Internal error: {0}")]
    Internal(String),
}

impl IntoResponse for ReceiverError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            ReceiverError::AuthenticationFailed(_) => (StatusCode::UNAUTHORIZED, self.to_string()),
            ReceiverError::DeserializationFailed(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            ReceiverError::VerificationFailed(_) => (StatusCode::UNPROCESSABLE_ENTITY, self.to_string()),
            ReceiverError::InvalidFrame(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            ReceiverError::StreamEnded(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            ReceiverError::ConfigError(_) => (StatusCode::INTERNAL_SERVER_ERROR, self.to_string()),
            ReceiverError::ParquetWriteFailed(_)
            | ReceiverError::MetadataStoreFailed(_)
            | ReceiverError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, self.to_string()),
        };

        let body = serde_json::json!({
            "error": message,
            "code": status.as_u16()
        });

        (status, axum::Json(body)).into_response()
    }
}

impl From<anyhow::Error> for ReceiverError {
    fn from(err: anyhow::Error) -> Self {
        ReceiverError::Internal(err.to_string())
    }
}

impl From<std::io::Error> for ReceiverError {
    fn from(err: std::io::Error) -> Self {
        ReceiverError::Internal(err.to_string())
    }
}

impl From<rusqlite::Error> for ReceiverError {
    fn from(err: rusqlite::Error) -> Self {
        ReceiverError::MetadataStoreFailed(err.to_string())
    }
}

/// Result type alias for receiver operations.
pub type ReceiverResult<T> = Result<T, ReceiverError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        let err = ReceiverError::AuthenticationFailed("invalid token".to_string());
        assert!(err.to_string().contains("invalid token"));
    }

    #[test]
    fn test_error_into_response() {
        let err = ReceiverError::DeserializationFailed("bad payload".to_string());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
