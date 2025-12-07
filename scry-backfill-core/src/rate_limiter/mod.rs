//! Token bucket rate limiter implementation.
//!
//! Provides rate limiting for both rows/sec and bytes/sec with burst support.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::debug;

use crate::config::RateLimiterConfig;

/// Token bucket rate limiter with dual limits (rows and bytes).
pub struct RateLimiter {
    config: RateLimiterConfig,
    /// Available row tokens.
    row_tokens: AtomicU64,
    /// Available byte tokens.
    byte_tokens: AtomicU64,
    /// Last refill time.
    last_refill: parking_lot::Mutex<Instant>,
    /// Maximum row tokens (burst capacity).
    max_row_tokens: u64,
    /// Maximum byte tokens (burst capacity).
    max_byte_tokens: u64,
}

impl RateLimiter {
    /// Create a new rate limiter from config.
    pub fn new(config: RateLimiterConfig) -> Self {
        let max_row_tokens =
            (config.max_rows_per_second as f64 * config.burst_multiplier) as u64;
        let max_byte_tokens =
            (config.max_bytes_per_second as f64 * config.burst_multiplier) as u64;

        Self {
            row_tokens: AtomicU64::new(max_row_tokens),
            byte_tokens: AtomicU64::new(max_byte_tokens),
            last_refill: parking_lot::Mutex::new(Instant::now()),
            max_row_tokens,
            max_byte_tokens,
            config,
        }
    }

    /// Check if rate limiting is enabled.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Acquire tokens for a number of rows and bytes.
    ///
    /// Blocks until tokens are available.
    pub async fn acquire(&self, rows: u64, bytes: u64) -> AcquireResult {
        if !self.config.enabled {
            return AcquireResult {
                waited: Duration::ZERO,
            };
        }

        let start = Instant::now();
        loop {
            self.refill();

            // Try to acquire row tokens
            let current_rows = self.row_tokens.load(Ordering::SeqCst);
            if current_rows < rows {
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            }

            // Try to acquire byte tokens
            let current_bytes = self.byte_tokens.load(Ordering::SeqCst);
            if current_bytes < bytes {
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            }

            // Try to atomically acquire both
            if self
                .row_tokens
                .compare_exchange(
                    current_rows,
                    current_rows - rows,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
            {
                continue;
            }

            if self
                .byte_tokens
                .compare_exchange(
                    current_bytes,
                    current_bytes - bytes,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
            {
                // Refund row tokens
                self.row_tokens.fetch_add(rows, Ordering::SeqCst);
                continue;
            }

            let waited = start.elapsed();
            if waited > Duration::from_millis(10) {
                debug!(
                    rows = rows,
                    bytes = bytes,
                    waited_ms = waited.as_millis() as u64,
                    "Rate limiter wait"
                );
            }

            return AcquireResult { waited };
        }
    }

    /// Acquire tokens for a single row.
    pub async fn acquire_row(&self, bytes: u64) -> AcquireResult {
        self.acquire(1, bytes).await
    }

    /// Try to acquire tokens without blocking.
    ///
    /// Returns `None` if tokens are not available.
    pub fn try_acquire(&self, rows: u64, bytes: u64) -> Option<AcquireResult> {
        if !self.config.enabled {
            return Some(AcquireResult {
                waited: Duration::ZERO,
            });
        }

        self.refill();

        let current_rows = self.row_tokens.load(Ordering::SeqCst);
        if current_rows < rows {
            return None;
        }

        let current_bytes = self.byte_tokens.load(Ordering::SeqCst);
        if current_bytes < bytes {
            return None;
        }

        if self
            .row_tokens
            .compare_exchange(
                current_rows,
                current_rows - rows,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return None;
        }

        if self
            .byte_tokens
            .compare_exchange(
                current_bytes,
                current_bytes - bytes,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            // Refund row tokens
            self.row_tokens.fetch_add(rows, Ordering::SeqCst);
            return None;
        }

        Some(AcquireResult {
            waited: Duration::ZERO,
        })
    }

    /// Get current available row tokens.
    pub fn available_row_tokens(&self) -> u64 {
        self.refill();
        self.row_tokens.load(Ordering::SeqCst)
    }

    /// Get current available byte tokens.
    pub fn available_byte_tokens(&self) -> u64 {
        self.refill();
        self.byte_tokens.load(Ordering::SeqCst)
    }

    /// Refill tokens based on elapsed time.
    fn refill(&self) {
        let mut last_refill = self.last_refill.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(*last_refill);

        if elapsed < Duration::from_millis(1) {
            return;
        }

        let elapsed_secs = elapsed.as_secs_f64();

        // Calculate tokens to add
        let row_tokens_to_add =
            (self.config.max_rows_per_second as f64 * elapsed_secs) as u64;
        let byte_tokens_to_add =
            (self.config.max_bytes_per_second as f64 * elapsed_secs) as u64;

        // Add tokens (capped at max)
        let current_rows = self.row_tokens.load(Ordering::SeqCst);
        let new_rows = (current_rows + row_tokens_to_add).min(self.max_row_tokens);
        self.row_tokens.store(new_rows, Ordering::SeqCst);

        let current_bytes = self.byte_tokens.load(Ordering::SeqCst);
        let new_bytes = (current_bytes + byte_tokens_to_add).min(self.max_byte_tokens);
        self.byte_tokens.store(new_bytes, Ordering::SeqCst);

        *last_refill = now;
    }
}

/// Result of acquiring rate limit tokens.
#[derive(Debug, Clone)]
pub struct AcquireResult {
    /// Time spent waiting for tokens.
    pub waited: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_limiter() {
        let limiter = RateLimiter::new(RateLimiterConfig {
            enabled: false,
            ..Default::default()
        });

        assert!(!limiter.is_enabled());
        assert!(limiter.try_acquire(1000, 1000000).is_some());
    }

    #[tokio::test]
    async fn test_acquire_within_limit() {
        let limiter = RateLimiter::new(RateLimiterConfig {
            enabled: true,
            max_rows_per_second: 1000,
            max_bytes_per_second: 1_000_000,
            burst_multiplier: 2.0,
        });

        // Should be able to acquire burst amount immediately
        let result = limiter.acquire(100, 10000).await;
        assert!(result.waited < Duration::from_millis(10));
    }

    #[test]
    fn test_try_acquire_exhausts_tokens() {
        let limiter = RateLimiter::new(RateLimiterConfig {
            enabled: true,
            max_rows_per_second: 100,
            max_bytes_per_second: 10000,
            burst_multiplier: 1.0, // No burst
        });

        // First acquire should succeed
        assert!(limiter.try_acquire(100, 10000).is_some());

        // Second acquire should fail (no tokens left)
        assert!(limiter.try_acquire(1, 1).is_none());
    }

    #[tokio::test]
    async fn test_tokens_refill_over_time() {
        let limiter = RateLimiter::new(RateLimiterConfig {
            enabled: true,
            max_rows_per_second: 1000,
            max_bytes_per_second: 100000,
            burst_multiplier: 1.0,
        });

        // Exhaust tokens
        limiter.try_acquire(1000, 100000);
        assert!(limiter.try_acquire(1, 1).is_none());

        // Wait for refill
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Should have some tokens now (~100 rows, ~10000 bytes)
        assert!(limiter.available_row_tokens() > 50);
    }
}
