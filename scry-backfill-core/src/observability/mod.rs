//! Observability infrastructure: metrics, health checks, and logging.

mod health;
pub mod metrics;

pub use health::{HealthCheck, HealthStatus, ComponentHealth};
pub use metrics::{Metrics, OperationalMode};
