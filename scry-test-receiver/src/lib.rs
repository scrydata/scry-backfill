//! HTTP FlatBuffer receiver for testing and verification.
//!
//! This crate provides an HTTP/2 server that accepts `DatabaseEventBatch` payloads
//! for end-to-end testing, benchmarking, and data continuity verification.
//!
//! # Features
//!
//! - **HTTP/2 streaming** - Long-lived connections with length-prefixed batch frames
//! - **Parquet output** - Files partitioned by `{source_id}/{date}/`
//! - **SQLite metadata** - Tracks files, sequences, and schema versions
//! - **Verification** - Row checksums, sequence validation, schema drift detection
//! - **Bearer auth** - Token-based authentication
//!
//! # Example
//!
//! ```ignore
//! use scry_test_receiver::{ReceiverConfig, TestReceiverServer};
//!
//! let config = ReceiverConfig::default();
//! let server = TestReceiverServer::new(config)?;
//! server.run(shutdown_rx).await?;
//! ```

pub mod auth;
pub mod config;
pub mod error;
pub mod fixtures;
pub mod handlers;
pub mod metadata_store;
pub mod metrics;
pub mod parquet_writer;
pub mod server;
pub mod stream_handler;
pub mod verification;

// Re-export main types
pub use config::ReceiverConfig;
pub use error::ReceiverError;
pub use fixtures::{BenchFixtures, FixtureConfig};
pub use metadata_store::MetadataStore;
pub use metrics::ReceiverMetrics;
pub use server::TestReceiverServer;
pub use verification::Verifier;
