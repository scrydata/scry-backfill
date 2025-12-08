//! Observability infrastructure: metrics, health checks, and logging.

mod health;
pub mod metrics;
pub mod metrics_server;

pub use health::{ComponentHealth, HealthCheck, HealthStatus};
pub use metrics::{Metrics, OperationalMode};
pub use metrics_server::MetricsServer;
