//! Lock-free circuit breaker implementation.
//!
//! Uses atomic operations for thread-safe state management.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Circuit breaker configuration.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Number of failures before opening the circuit.
    pub failure_threshold: u32,
    /// Number of successes in half-open state before closing.
    pub success_threshold: u32,
    /// Time to wait in open state before trying half-open.
    pub open_timeout: Duration,
    /// Sliding window for counting failures.
    pub window: Duration,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            success_threshold: 2,
            open_timeout: Duration::from_secs(30),
            window: Duration::from_secs(60),
        }
    }
}

impl CircuitBreakerConfig {
    /// Create from resilience config.
    pub fn from_resilience(config: &crate::config::ResilienceConfig) -> Self {
        Self {
            failure_threshold: config.circuit_breaker_failure_threshold,
            success_threshold: config.circuit_breaker_success_threshold,
            open_timeout: config.circuit_breaker_open_timeout(),
            window: config.circuit_breaker_window(),
        }
    }
}

/// Circuit breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Circuit is closed, requests flow through normally.
    Closed = 0,
    /// Circuit is open, requests are rejected immediately.
    Open = 1,
    /// Circuit is testing if the service has recovered.
    HalfOpen = 2,
}

impl From<u32> for CircuitState {
    fn from(value: u32) -> Self {
        match value {
            0 => Self::Closed,
            1 => Self::Open,
            2 => Self::HalfOpen,
            _ => Self::Closed,
        }
    }
}

/// Lock-free circuit breaker.
///
/// Thread-safe circuit breaker using atomic operations.
pub struct CircuitBreaker {
    name: String,
    config: CircuitBreakerConfig,
    /// Current state (0=Closed, 1=Open, 2=HalfOpen).
    state: AtomicU32,
    /// Failure count in current window.
    failure_count: AtomicU32,
    /// Success count in half-open state.
    half_open_successes: AtomicU32,
    /// Timestamp when state last changed (millis since epoch or start).
    state_changed_at: AtomicU64,
    /// Timestamp when window started.
    window_start: AtomicU64,
    /// Reference instant for timestamps.
    start_instant: Instant,
}

impl CircuitBreaker {
    /// Create a new circuit breaker.
    pub fn new(name: impl Into<String>, config: CircuitBreakerConfig) -> Self {
        let now = Instant::now();
        Self {
            name: name.into(),
            config,
            state: AtomicU32::new(CircuitState::Closed as u32),
            failure_count: AtomicU32::new(0),
            half_open_successes: AtomicU32::new(0),
            state_changed_at: AtomicU64::new(0),
            window_start: AtomicU64::new(0),
            start_instant: now,
        }
    }

    /// Get the current state.
    pub fn get_state(&self) -> CircuitState {
        self.maybe_transition_from_open();
        CircuitState::from(self.state.load(Ordering::SeqCst))
    }

    /// Check if requests should be allowed.
    pub fn allow_request(&self) -> bool {
        match self.get_state() {
            CircuitState::Closed => true,
            CircuitState::Open => false,
            CircuitState::HalfOpen => true, // Allow test request
        }
    }

    /// Record a successful operation.
    pub fn record_success(&self) {
        let state = self.get_state();
        match state {
            CircuitState::Closed => {
                // Reset failure count on success
                self.failure_count.store(0, Ordering::SeqCst);
            }
            CircuitState::HalfOpen => {
                let successes = self.half_open_successes.fetch_add(1, Ordering::SeqCst) + 1;
                debug!(
                    circuit = %self.name,
                    successes = successes,
                    threshold = self.config.success_threshold,
                    "Circuit breaker half-open success"
                );
                if successes >= self.config.success_threshold {
                    self.transition_to(CircuitState::Closed);
                }
            }
            CircuitState::Open => {
                // Shouldn't happen, but handle gracefully
            }
        }
    }

    /// Record a failed operation.
    pub fn record_failure(&self) {
        let state = self.get_state();
        match state {
            CircuitState::Closed => {
                self.maybe_reset_window();
                let failures = self.failure_count.fetch_add(1, Ordering::SeqCst) + 1;
                debug!(
                    circuit = %self.name,
                    failures = failures,
                    threshold = self.config.failure_threshold,
                    "Circuit breaker failure recorded"
                );
                if failures >= self.config.failure_threshold {
                    self.transition_to(CircuitState::Open);
                }
            }
            CircuitState::HalfOpen => {
                // Single failure in half-open returns to open
                warn!(
                    circuit = %self.name,
                    "Circuit breaker failure in half-open, returning to open"
                );
                self.transition_to(CircuitState::Open);
            }
            CircuitState::Open => {
                // Already open
            }
        }
    }

    /// Get the current failure count.
    pub fn failure_count(&self) -> u32 {
        self.failure_count.load(Ordering::SeqCst)
    }

    /// Get the name of this circuit breaker.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Reset the circuit breaker to closed state.
    pub fn reset(&self) {
        self.transition_to(CircuitState::Closed);
        self.failure_count.store(0, Ordering::SeqCst);
        self.half_open_successes.store(0, Ordering::SeqCst);
        info!(circuit = %self.name, "Circuit breaker reset");
    }

    /// Current timestamp in milliseconds since start.
    fn now_millis(&self) -> u64 {
        self.start_instant.elapsed().as_millis() as u64
    }

    /// Transition to a new state.
    fn transition_to(&self, new_state: CircuitState) {
        let old_state = CircuitState::from(self.state.swap(new_state as u32, Ordering::SeqCst));
        if old_state != new_state {
            self.state_changed_at
                .store(self.now_millis(), Ordering::SeqCst);

            match new_state {
                CircuitState::Closed => {
                    self.failure_count.store(0, Ordering::SeqCst);
                    self.half_open_successes.store(0, Ordering::SeqCst);
                    info!(
                        circuit = %self.name,
                        old_state = ?old_state,
                        "Circuit breaker closed"
                    );
                }
                CircuitState::Open => {
                    self.half_open_successes.store(0, Ordering::SeqCst);
                    warn!(
                        circuit = %self.name,
                        old_state = ?old_state,
                        failures = self.failure_count.load(Ordering::SeqCst),
                        "Circuit breaker opened"
                    );
                }
                CircuitState::HalfOpen => {
                    self.half_open_successes.store(0, Ordering::SeqCst);
                    info!(
                        circuit = %self.name,
                        old_state = ?old_state,
                        "Circuit breaker half-open"
                    );
                }
            }
        }
    }

    /// Check if we should transition from open to half-open.
    fn maybe_transition_from_open(&self) {
        if self.state.load(Ordering::SeqCst) == CircuitState::Open as u32 {
            let state_changed = self.state_changed_at.load(Ordering::SeqCst);
            let elapsed = self.now_millis().saturating_sub(state_changed);
            if elapsed >= self.config.open_timeout.as_millis() as u64 {
                // Try to transition to half-open
                let _ = self.state.compare_exchange(
                    CircuitState::Open as u32,
                    CircuitState::HalfOpen as u32,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                if self.state.load(Ordering::SeqCst) == CircuitState::HalfOpen as u32 {
                    self.state_changed_at
                        .store(self.now_millis(), Ordering::SeqCst);
                    info!(
                        circuit = %self.name,
                        "Circuit breaker transitioning to half-open"
                    );
                }
            }
        }
    }

    /// Reset the failure window if it has expired.
    fn maybe_reset_window(&self) {
        let window_start = self.window_start.load(Ordering::SeqCst);
        let now = self.now_millis();
        if now.saturating_sub(window_start) >= self.config.window.as_millis() as u64 {
            // Window has expired, reset counter
            self.window_start.store(now, Ordering::SeqCst);
            self.failure_count.store(0, Ordering::SeqCst);
        }
    }
}

/// Error returned when circuit is open.
#[derive(Debug, Clone)]
pub struct CircuitOpenError {
    /// Name of the circuit.
    pub circuit_name: String,
}

impl std::fmt::Display for CircuitOpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Circuit breaker '{}' is open", self.circuit_name)
    }
}

impl std::error::Error for CircuitOpenError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_initial_state_is_closed() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());
        assert_eq!(cb.get_state(), CircuitState::Closed);
        assert!(cb.allow_request());
    }

    #[test]
    fn test_opens_after_threshold() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 3,
                ..Default::default()
            },
        );

        cb.record_failure();
        cb.record_failure();
        assert_eq!(cb.get_state(), CircuitState::Closed);

        cb.record_failure();
        assert_eq!(cb.get_state(), CircuitState::Open);
        assert!(!cb.allow_request());
    }

    #[test]
    fn test_success_resets_failure_count() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 3,
                ..Default::default()
            },
        );

        cb.record_failure();
        cb.record_failure();
        assert_eq!(cb.failure_count(), 2);

        cb.record_success();
        assert_eq!(cb.failure_count(), 0);
        assert_eq!(cb.get_state(), CircuitState::Closed);
    }

    #[test]
    fn test_half_open_closes_on_success() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 1,
                success_threshold: 2,
                open_timeout: Duration::from_millis(1),
                ..Default::default()
            },
        );

        // Open the circuit
        cb.record_failure();
        assert_eq!(cb.get_state(), CircuitState::Open);

        // Wait for timeout
        std::thread::sleep(Duration::from_millis(5));

        // Should be half-open now
        assert_eq!(cb.get_state(), CircuitState::HalfOpen);

        // Record successes
        cb.record_success();
        assert_eq!(cb.get_state(), CircuitState::HalfOpen);

        cb.record_success();
        assert_eq!(cb.get_state(), CircuitState::Closed);
    }

    #[test]
    fn test_half_open_opens_on_failure() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 1,
                success_threshold: 3,
                open_timeout: Duration::from_millis(1),
                ..Default::default()
            },
        );

        // Open the circuit
        cb.record_failure();

        // Wait for timeout
        std::thread::sleep(Duration::from_millis(5));

        // Should be half-open
        assert_eq!(cb.get_state(), CircuitState::HalfOpen);

        // Failure in half-open returns to open
        cb.record_failure();
        assert_eq!(cb.get_state(), CircuitState::Open);
    }

    #[test]
    fn test_reset() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 1,
                ..Default::default()
            },
        );

        cb.record_failure();
        assert_eq!(cb.get_state(), CircuitState::Open);

        cb.reset();
        assert_eq!(cb.get_state(), CircuitState::Closed);
        assert_eq!(cb.failure_count(), 0);
    }

    #[test]
    fn test_window_resets_failure_count() {
        let cb = CircuitBreaker::new(
            "test",
            CircuitBreakerConfig {
                failure_threshold: 5,
                window: Duration::from_millis(10),
                ..Default::default()
            },
        );

        cb.record_failure();
        cb.record_failure();
        assert_eq!(cb.failure_count(), 2);

        // Wait for window to expire
        std::thread::sleep(Duration::from_millis(15));

        // Next failure should reset the window
        cb.record_failure();
        assert_eq!(cb.failure_count(), 1);
    }
}
