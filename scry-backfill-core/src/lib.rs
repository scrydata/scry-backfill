//! # scry-backfill-core
//!
//! Core abstractions for the scry-backfill database replication system.
//!
//! This crate provides:
//! - Configuration management (12-factor app compliant)
//! - Protocol traits for database connectors
//! - Resilience patterns (retry, circuit breaker)
//! - Rate limiting
//! - Observability (metrics, health checks)

pub mod config;
pub mod event_receiver;
pub mod observability;
pub mod orchestrator;
pub mod protocol;
pub mod rate_limiter;
pub mod resilience;

pub use config::Config;
pub use protocol::{BackfillProtocol, SourceConnector, TargetWriter};
pub use resilience::{CircuitBreaker, RetryStrategy};
