//! scry-backfill-pg library: PostgreSQL implementation for database replication.
//!
//! This module provides PostgreSQL-specific implementations of the core backfill traits:
//! - [`source::PostgresSourceConnector`] - Reads data from PostgreSQL via COPY and logical replication
//!
//! Events are streamed to scry-platform via the producer module.
//!
//! ## Module Structure
//!
//! - `source` - Source connector for reading from PostgreSQL
//! - `types` - PostgreSQL type OID constants and binary encoding/decoding
//! - `protocol` - BackfillProtocol implementation
//! - `producer` - HTTP/2 streaming client for scry-platform

pub mod producer;
pub mod protocol;
pub mod source;
pub mod types;
