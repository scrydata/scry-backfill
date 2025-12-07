//! Retry strategy with exponential backoff and jitter.

use rand::Rng;
use std::future::Future;
use std::time::Duration;
use tracing::{debug, warn};

/// Retry configuration.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts.
    pub max_attempts: u32,
    /// Initial backoff duration.
    pub initial_backoff: Duration,
    /// Maximum backoff duration.
    pub max_backoff: Duration,
    /// Backoff multiplier for exponential growth.
    pub backoff_multiplier: f64,
    /// Jitter factor (0.0 - 1.0) to add randomness.
    pub jitter_factor: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(5000),
            backoff_multiplier: 2.0,
            jitter_factor: 0.1,
        }
    }
}

impl RetryConfig {
    /// Create from resilience config.
    pub fn from_resilience(config: &crate::config::ResilienceConfig) -> Self {
        Self {
            max_attempts: config.retry_max_attempts,
            initial_backoff: config.initial_backoff(),
            max_backoff: config.max_backoff(),
            backoff_multiplier: config.retry_backoff_multiplier,
            jitter_factor: config.retry_jitter_factor,
        }
    }
}

/// Retry strategy with exponential backoff.
#[derive(Debug, Clone)]
pub struct RetryStrategy {
    config: RetryConfig,
}

impl RetryStrategy {
    /// Create a new retry strategy with the given config.
    pub fn new(config: RetryConfig) -> Self {
        Self { config }
    }

    /// Calculate the backoff duration for a given attempt (0-indexed).
    pub fn calculate_backoff(&self, attempt: u32) -> Duration {
        let base_backoff = self.config.initial_backoff.as_millis() as f64
            * self.config.backoff_multiplier.powi(attempt as i32);

        let capped_backoff = base_backoff.min(self.config.max_backoff.as_millis() as f64);

        // Add jitter
        let jitter_range = capped_backoff * self.config.jitter_factor;
        let jitter = rand::thread_rng().gen_range(0.0..=jitter_range);

        Duration::from_millis((capped_backoff + jitter) as u64)
    }

    /// Get the sequence of backoff durations (without jitter, for testing).
    pub fn get_backoff_sequence(&self) -> Vec<u64> {
        (0..self.config.max_attempts)
            .map(|attempt| {
                let base = self.config.initial_backoff.as_millis() as f64
                    * self.config.backoff_multiplier.powi(attempt as i32);
                base.min(self.config.max_backoff.as_millis() as f64) as u64
            })
            .collect()
    }

    /// Execute an operation with retry.
    ///
    /// The operation is retried if it returns an error and the error is deemed retryable
    /// by the provided classifier function.
    pub async fn execute<F, Fut, T, E>(
        &self,
        operation_name: &str,
        mut operation: F,
        is_retryable: impl Fn(&E) -> bool,
    ) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        let mut attempt = 0;

        loop {
            match operation().await {
                Ok(result) => {
                    if attempt > 0 {
                        debug!(
                            operation = operation_name,
                            attempts = attempt + 1,
                            "Operation succeeded after retries"
                        );
                    }
                    return Ok(result);
                }
                Err(error) => {
                    if attempt + 1 >= self.config.max_attempts {
                        warn!(
                            operation = operation_name,
                            attempts = attempt + 1,
                            error = %error,
                            "Operation failed after max retries"
                        );
                        return Err(error);
                    }

                    if !is_retryable(&error) {
                        debug!(
                            operation = operation_name,
                            error = %error,
                            "Operation failed with non-retryable error"
                        );
                        return Err(error);
                    }

                    let backoff = self.calculate_backoff(attempt);
                    warn!(
                        operation = operation_name,
                        attempt = attempt + 1,
                        max_attempts = self.config.max_attempts,
                        backoff_ms = backoff.as_millis() as u64,
                        error = %error,
                        "Operation failed, retrying"
                    );

                    tokio::time::sleep(backoff).await;
                    attempt += 1;
                }
            }
        }
    }

    /// Execute an operation with retry, using a simple retry-all-errors policy.
    pub async fn execute_simple<F, Fut, T, E>(&self, operation_name: &str, operation: F) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        self.execute(operation_name, operation, |_| true).await
    }
}

impl Default for RetryStrategy {
    fn default() -> Self {
        Self::new(RetryConfig::default())
    }
}

/// Extension trait for easily retrying futures.
pub trait Retryable<T, E> {
    /// Retry this operation with the given strategy.
    fn with_retry(
        self,
        strategy: &RetryStrategy,
        operation_name: &str,
        is_retryable: impl Fn(&E) -> bool,
    ) -> impl Future<Output = Result<T, E>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_backoff_sequence() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(1000),
            backoff_multiplier: 2.0,
            jitter_factor: 0.0,
        });

        let sequence = strategy.get_backoff_sequence();
        assert_eq!(sequence, vec![100, 200, 400, 800]);
    }

    #[test]
    fn test_backoff_respects_max() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(300),
            backoff_multiplier: 2.0,
            jitter_factor: 0.0,
        });

        let sequence = strategy.get_backoff_sequence();
        assert_eq!(sequence, vec![100, 200, 300, 300, 300]);
    }

    #[test]
    fn test_backoff_with_jitter_is_bounded() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(1000),
            backoff_multiplier: 2.0,
            jitter_factor: 0.1,
        });

        for attempt in 0..3 {
            let backoff = strategy.calculate_backoff(attempt);
            // Base backoff at attempt 0 is 100, with 10% jitter max is 110
            // At attempt 1: 200 + up to 20 = 220
            // At attempt 2: 400 + up to 40 = 440
            let base = 100.0 * 2.0_f64.powi(attempt as i32);
            let max_with_jitter = (base * 1.1) as u64;
            assert!(
                backoff.as_millis() as u64 <= max_with_jitter,
                "Backoff {} exceeded max {} at attempt {}",
                backoff.as_millis(),
                max_with_jitter,
                attempt
            );
        }
    }

    #[tokio::test]
    async fn test_retry_succeeds_immediately() {
        let strategy = RetryStrategy::default();
        let call_count = Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let result: Result<i32, &str> = strategy
            .execute_simple("test", || {
                let count = call_count_clone.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(42)
                }
            })
            .await;

        assert_eq!(result, Ok(42));
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_retry_succeeds_after_failures() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(10),
            backoff_multiplier: 2.0,
            jitter_factor: 0.0,
        });

        let call_count = Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let result: Result<i32, &str> = strategy
            .execute_simple("test", || {
                let count = call_count_clone.clone();
                async move {
                    let n = count.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err("transient error")
                    } else {
                        Ok(42)
                    }
                }
            })
            .await;

        assert_eq!(result, Ok(42));
        assert_eq!(call_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_retry_fails_after_max_attempts() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(10),
            backoff_multiplier: 2.0,
            jitter_factor: 0.0,
        });

        let call_count = Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let result: Result<i32, &str> = strategy
            .execute_simple("test", || {
                let count = call_count_clone.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Err("permanent error")
                }
            })
            .await;

        assert_eq!(result, Err("permanent error"));
        assert_eq!(call_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_retry_skips_non_retryable_errors() {
        let strategy = RetryStrategy::new(RetryConfig {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(1),
            ..Default::default()
        });

        let call_count = Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let result: Result<i32, &str> = strategy
            .execute(
                "test",
                || {
                    let count = call_count_clone.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        Err("auth error")
                    }
                },
                |err| *err != "auth error",
            )
            .await;

        assert_eq!(result, Err("auth error"));
        // Should only be called once since error is not retryable
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
    }
}
