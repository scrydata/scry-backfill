//! scry-backfill-pg library: PostgreSQL implementation for database replication.
//!
//! This module provides PostgreSQL-specific implementations of the core backfill traits:
//! - [`source::PostgresSourceConnector`] - Reads data from PostgreSQL via COPY and logical replication
//! - [`target::PostgresTargetWriter`] - Writes data to PostgreSQL via COPY and DML
//!
//! ## Module Structure
//!
//! - `source` - Source connector for reading from PostgreSQL
//! - `target` - Target writer for writing to PostgreSQL
//! - `types` - PostgreSQL type OID constants and binary encoding/decoding
//! - `protocol` - BackfillProtocol implementation (stub)
//! - `producer` - HTTP/2 streaming client for test receiver

pub mod producer;
pub mod protocol;
pub mod source;
pub mod target;
pub mod types;
