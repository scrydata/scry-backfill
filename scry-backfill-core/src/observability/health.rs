//! Health check infrastructure.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Overall health status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    /// All components healthy.
    Healthy,
    /// Some components degraded but functional.
    Degraded,
    /// Critical failure.
    Unhealthy,
}

/// Health status of a single component.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentHealth {
    /// Component status.
    pub status: HealthStatus,
    /// Optional latency measurement in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    /// Optional message with details.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ComponentHealth {
    /// Create a healthy status.
    pub fn healthy() -> Self {
        Self {
            status: HealthStatus::Healthy,
            latency_ms: None,
            message: None,
        }
    }

    /// Create a healthy status with latency.
    pub fn healthy_with_latency(latency_ms: u64) -> Self {
        Self {
            status: HealthStatus::Healthy,
            latency_ms: Some(latency_ms),
            message: None,
        }
    }

    /// Create a degraded status.
    pub fn degraded(message: impl Into<String>) -> Self {
        Self {
            status: HealthStatus::Degraded,
            latency_ms: None,
            message: Some(message.into()),
        }
    }

    /// Create an unhealthy status.
    pub fn unhealthy(message: impl Into<String>) -> Self {
        Self {
            status: HealthStatus::Unhealthy,
            latency_ms: None,
            message: Some(message.into()),
        }
    }
}

/// Full health check response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthCheck {
    /// Overall status.
    pub status: HealthStatus,
    /// Individual component statuses.
    pub components: HashMap<String, ComponentHealth>,
    /// Health check results.
    pub checks: HashMap<String, bool>,
}

impl HealthCheck {
    /// Create a new health check response.
    pub fn new() -> Self {
        Self {
            status: HealthStatus::Healthy,
            components: HashMap::new(),
            checks: HashMap::new(),
        }
    }

    /// Add a component health status.
    pub fn add_component(&mut self, name: impl Into<String>, health: ComponentHealth) {
        let name = name.into();
        // Update overall status based on component status
        match health.status {
            HealthStatus::Unhealthy => self.status = HealthStatus::Unhealthy,
            HealthStatus::Degraded if self.status == HealthStatus::Healthy => {
                self.status = HealthStatus::Degraded
            }
            _ => {}
        }
        self.components.insert(name, health);
    }

    /// Add a check result.
    pub fn add_check(&mut self, name: impl Into<String>, passed: bool) {
        let name = name.into();
        if !passed && self.status == HealthStatus::Healthy {
            self.status = HealthStatus::Degraded;
        }
        self.checks.insert(name, passed);
    }
}

impl Default for HealthCheck {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_health_check_aggregation() {
        let mut health = HealthCheck::new();
        assert_eq!(health.status, HealthStatus::Healthy);

        health.add_component("db", ComponentHealth::healthy_with_latency(5));
        assert_eq!(health.status, HealthStatus::Healthy);

        health.add_component("cache", ComponentHealth::degraded("high latency"));
        assert_eq!(health.status, HealthStatus::Degraded);

        health.add_component("queue", ComponentHealth::unhealthy("connection refused"));
        assert_eq!(health.status, HealthStatus::Unhealthy);
    }

    #[test]
    fn test_health_check_serialization() {
        let mut health = HealthCheck::new();
        health.add_component("source", ComponentHealth::healthy_with_latency(2));
        health.add_check("replication_active", true);

        let json = serde_json::to_string(&health).expect("serialization");
        assert!(json.contains("\"status\":\"healthy\""));
        assert!(json.contains("\"latency_ms\":2"));
    }
}
