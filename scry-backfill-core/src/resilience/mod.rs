//! Resilience patterns for handling transient failures.
//!
//! Provides:
//! - Retry with exponential backoff and jitter
//! - Circuit breaker for fail-fast behavior

mod circuit_breaker;
mod retry;

pub use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};
pub use retry::{RetryConfig, RetryStrategy};
