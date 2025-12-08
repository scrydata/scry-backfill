# Resilience Patterns

This document describes the fault tolerance mechanisms in scry-backfill: retry with exponential backoff, circuit breaker, and rate limiting.

## Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    Request Flow                                  │
│                                                                  │
│  ┌──────────┐    ┌─────────────────┐    ┌───────────────────┐   │
│  │  Client  │───>│ Circuit Breaker │───>│ Retry Strategy    │   │
│  └──────────┘    │                 │    │ (with backoff)    │   │
│                  │  CLOSED: allow  │    │                   │   │
│                  │  OPEN: reject   │    │ 1. Try operation  │   │
│                  │  HALF: test     │    │ 2. On fail: wait  │   │
│                  └────────┬────────┘    │ 3. Retry or fail  │   │
│                           │             └─────────┬─────────┘   │
│                           │                       │              │
│                           v                       v              │
│                  ┌────────────────┐    ┌───────────────────┐    │
│                  │ Rate Limiter   │    │ Database/Service  │    │
│                  │ (Token Bucket) │───>│                   │    │
│                  └────────────────┘    └───────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
```

## Retry with Exponential Backoff

### Configuration

```rust
pub struct RetryConfig {
    /// Maximum number of retry attempts
    pub max_attempts: u32,           // Default: 3

    /// Initial backoff duration
    pub initial_backoff: Duration,   // Default: 50ms

    /// Maximum backoff duration
    pub max_backoff: Duration,       // Default: 5000ms

    /// Backoff multiplier for exponential growth
    pub backoff_multiplier: f64,     // Default: 2.0

    /// Jitter factor (0.0 - 1.0) to add randomness
    pub jitter_factor: f64,          // Default: 0.1
}
```

### Backoff Calculation

```
backoff = min(initial_backoff * multiplier^attempt, max_backoff)
jitter = random(0, backoff * jitter_factor)
wait_time = backoff + jitter
```

Example sequence (initial=50ms, multiplier=2.0, max=5000ms, jitter=0.1):
```
Attempt 0: 50ms + 0-5ms jitter
Attempt 1: 100ms + 0-10ms jitter
Attempt 2: 200ms + 0-20ms jitter
Attempt 3: 400ms + 0-40ms jitter
...
Attempt N: 5000ms (capped) + 0-500ms jitter
```

### Usage

```rust
let strategy = RetryStrategy::new(RetryConfig {
    max_attempts: 5,
    initial_backoff: Duration::from_millis(100),
    max_backoff: Duration::from_secs(10),
    backoff_multiplier: 2.0,
    jitter_factor: 0.1,
});

// With custom retry classifier
let result = strategy.execute(
    "database_query",
    || async { perform_query().await },
    |error| {
        // Return true if error is retryable
        matches!(error, DbError::ConnectionLost | DbError::Timeout)
    },
).await;

// Simple: retry all errors
let result = strategy.execute_simple(
    "database_query",
    || async { perform_query().await },
).await;
```

### Logging

Retry events are logged with tracing:
```
WARN retry attempt=1 max_attempts=3 backoff_ms=100 error="connection timeout" "Operation failed, retrying"
DEBUG retry attempts=3 "Operation succeeded after retries"
WARN retry attempts=3 error="connection refused" "Operation failed after max retries"
```

## Circuit Breaker

### States

```
         ┌─────────────────────────────────────────┐
         │                                         │
         ▼                                         │
    ┌─────────┐  failures >= threshold   ┌────────┴┐
    │ CLOSED  │─────────────────────────>│  OPEN   │
    └────┬────┘                          └────┬────┘
         │                                    │
         │                          timeout expired
         │                                    │
         │ successes >= threshold    ┌────────▼────────┐
         └───────────────────────────│   HALF-OPEN    │
                                     └────────┬────────┘
                                              │
                                     failure  │
                                              ▼
                                         back to OPEN
```

| State | Behavior |
|-------|----------|
| **CLOSED** | Requests flow through normally. Failures are counted. |
| **OPEN** | Requests are rejected immediately (fail-fast). |
| **HALF-OPEN** | Limited requests allowed to test if service recovered. |

### Configuration

```rust
pub struct CircuitBreakerConfig {
    /// Number of failures before opening the circuit
    pub failure_threshold: u32,       // Default: 5

    /// Number of successes in half-open before closing
    pub success_threshold: u32,       // Default: 2

    /// Time to wait in open state before trying half-open
    pub open_timeout: Duration,       // Default: 30s

    /// Sliding window for counting failures
    pub window: Duration,             // Default: 60s
}
```

### Implementation

The circuit breaker uses lock-free atomic operations:

```rust
pub struct CircuitBreaker {
    name: String,
    config: CircuitBreakerConfig,
    state: AtomicU32,              // 0=Closed, 1=Open, 2=HalfOpen
    failure_count: AtomicU32,
    half_open_successes: AtomicU32,
    state_changed_at: AtomicU64,
    window_start: AtomicU64,
    start_instant: Instant,
}
```

### Usage

```rust
let cb = CircuitBreaker::new("database", CircuitBreakerConfig {
    failure_threshold: 5,
    success_threshold: 2,
    open_timeout: Duration::from_secs(30),
    window: Duration::from_secs(60),
});

// Check before operation
if cb.allow_request() {
    match perform_operation().await {
        Ok(result) => {
            cb.record_success();
            Ok(result)
        }
        Err(e) => {
            cb.record_failure();
            Err(e)
        }
    }
} else {
    Err(CircuitOpenError { circuit_name: cb.name().to_string() })
}
```

### Behavior Details

**CLOSED → OPEN:**
- Failures within the sliding window are counted
- When `failure_count >= failure_threshold`, circuit opens
- Success resets the failure count

**OPEN → HALF-OPEN:**
- After `open_timeout`, circuit transitions to half-open
- This happens lazily on the next `allow_request()` check

**HALF-OPEN → CLOSED:**
- Each success increments `half_open_successes`
- When `successes >= success_threshold`, circuit closes

**HALF-OPEN → OPEN:**
- Single failure immediately reopens the circuit

**Window Reset:**
- If `window` time passes, failure count resets
- Prevents old failures from keeping circuit open

### Logging

```
INFO circuit="database" "Circuit breaker opened" failures=5
INFO circuit="database" "Circuit breaker transitioning to half-open"
INFO circuit="database" "Circuit breaker closed"
WARN circuit="database" "Circuit breaker failure in half-open, returning to open"
```

## Rate Limiting

### Token Bucket Algorithm

The rate limiter uses a dual token bucket for both rows and bytes:

```
┌─────────────────────────────────────────┐
│           Rate Limiter                   │
│                                          │
│  ┌────────────────┐  ┌────────────────┐  │
│  │  Row Bucket    │  │  Byte Bucket   │  │
│  │                │  │                │  │
│  │  capacity: 20k │  │  capacity: 20M │  │
│  │  rate: 10k/s   │  │  rate: 10M/s   │  │
│  │  tokens: ████░░│  │  tokens: █████░│  │
│  └────────────────┘  └────────────────┘  │
│                                          │
│  Both conditions must be met to proceed  │
└─────────────────────────────────────────┘
```

### Configuration

```rust
pub struct RateLimiterConfig {
    /// Enable/disable rate limiting
    pub enabled: bool,              // Default: true

    /// Maximum rows per second
    pub max_rows_per_second: u64,   // Default: 10,000

    /// Maximum bytes per second
    pub max_bytes_per_second: u64,  // Default: 10,485,760 (10 MB)

    /// Burst multiplier for temporary spikes
    pub burst_multiplier: f64,      // Default: 2.0
}
```

### Burst Capacity

```
max_row_tokens = max_rows_per_second * burst_multiplier
max_byte_tokens = max_bytes_per_second * burst_multiplier

Example (default config):
  Row capacity: 10,000 * 2.0 = 20,000 tokens
  Byte capacity: 10 MB * 2.0 = 20 MB
```

### Implementation

```rust
pub struct RateLimiter {
    config: RateLimiterConfig,
    row_tokens: AtomicU64,
    byte_tokens: AtomicU64,
    last_refill: parking_lot::Mutex<Instant>,
    max_row_tokens: u64,
    max_byte_tokens: u64,
}
```

### Usage

```rust
let limiter = RateLimiter::new(RateLimiterConfig {
    enabled: true,
    max_rows_per_second: 10_000,
    max_bytes_per_second: 10_485_760,
    burst_multiplier: 2.0,
});

// Blocking acquire (waits for tokens)
let result = limiter.acquire(row_count, byte_count).await;
println!("Waited {:?} for tokens", result.waited);

// Convenience for single row
limiter.acquire_row(row_bytes).await;

// Non-blocking check
if let Some(result) = limiter.try_acquire(1, 100) {
    // Tokens acquired
} else {
    // Would need to wait
}

// Check current availability
let available_rows = limiter.available_row_tokens();
let available_bytes = limiter.available_byte_tokens();
```

### Token Refill

Tokens are refilled based on elapsed time:
```rust
fn refill(&self) {
    let elapsed_secs = now.duration_since(last_refill).as_secs_f64();

    let new_row_tokens = min(
        current_rows + (max_rows_per_second * elapsed_secs),
        max_row_tokens
    );

    let new_byte_tokens = min(
        current_bytes + (max_bytes_per_second * elapsed_secs),
        max_byte_tokens
    );
}
```

Refill happens:
- On every `acquire()` call
- Minimum granularity: 1ms

### Dual Condition

Both row and byte tokens must be available:

```rust
loop {
    refill();

    // Check row tokens
    if row_tokens < rows_needed {
        sleep(1ms);
        continue;
    }

    // Check byte tokens
    if byte_tokens < bytes_needed {
        sleep(1ms);
        continue;
    }

    // Atomic acquire both
    if acquire_row_tokens().is_err() { continue; }
    if acquire_byte_tokens().is_err() {
        refund_row_tokens();  // Rollback
        continue;
    }

    return success;
}
```

### Logging

```
DEBUG rate_limiter rows=1000 bytes=50000 waited_ms=150 "Rate limiter wait"
```

Note: Only logged when wait > 10ms to reduce noise.

## Combined Usage Pattern

Typical usage in the orchestrator:

```rust
// Rate limit each row during snapshot
for row in rows {
    let row_bytes = row.size_bytes() as u64;

    // Rate limiting
    rate_limiter.acquire(1, row_bytes).await;

    // The actual write operation could use circuit breaker + retry
    let write_result = circuit_breaker.execute(|| {
        retry_strategy.execute("write_row", || async {
            target.write_row(&row).await
        }, is_retryable)
    }).await;

    match write_result {
        Ok(_) => {}
        Err(CircuitOpenError { .. }) => {
            // Circuit open - wait or fail fast
        }
        Err(e) => {
            // Retries exhausted - send to DLQ
        }
    }
}
```

## Configuration from Config File

```toml
[resilience]
# Retry
retry_enabled = true
retry_max_attempts = 3
retry_initial_backoff_ms = 50
retry_max_backoff_ms = 5000
retry_backoff_multiplier = 2.0
retry_jitter_factor = 0.1

# Circuit breaker
circuit_breaker_enabled = true
circuit_breaker_failure_threshold = 5
circuit_breaker_success_threshold = 2
circuit_breaker_open_timeout_secs = 30
circuit_breaker_window_secs = 60

[rate_limiter]
enabled = true
max_rows_per_second = 10000
max_bytes_per_second = 10485760
burst_multiplier = 2.0
```

## Tuning Guidelines

### Retry Strategy

| Scenario | Recommendation |
|----------|----------------|
| Fast local network | Lower initial backoff (10-50ms) |
| Unstable remote DB | Higher max attempts (5+), longer max backoff |
| Batch operations | Lower jitter (0.05) for predictability |
| Many concurrent clients | Higher jitter (0.2-0.3) to spread retries |

### Circuit Breaker

| Scenario | Recommendation |
|----------|----------------|
| Critical service | Lower failure threshold (3), short timeout (15s) |
| Flaky service | Higher threshold (10), longer timeout (60s) |
| Slow recovery | Longer open timeout, higher success threshold |
| Fast recovery | Shorter open timeout (10s), success=1 |

### Rate Limiter

| Scenario | Recommendation |
|----------|----------------|
| Protect weak source | Lower limits (1000 rows/s) |
| Maximize throughput | Higher limits, disable if not needed |
| Bursty workload | Higher burst multiplier (3.0-4.0) |
| Steady stream | Lower burst multiplier (1.5) |

## Testing

```rust
#[tokio::test]
async fn test_retry_succeeds_after_failures() {
    let strategy = RetryStrategy::new(RetryConfig {
        max_attempts: 3,
        initial_backoff: Duration::from_millis(1),
        ..Default::default()
    });

    let call_count = Arc::new(AtomicU32::new(0));

    let result = strategy.execute_simple("test", || {
        let count = call_count.fetch_add(1, Ordering::SeqCst);
        async move {
            if count < 2 { Err("transient") } else { Ok(42) }
        }
    }).await;

    assert_eq!(result, Ok(42));
    assert_eq!(call_count.load(Ordering::SeqCst), 3);
}

#[test]
fn test_circuit_opens_after_threshold() {
    let cb = CircuitBreaker::new("test", CircuitBreakerConfig {
        failure_threshold: 3,
        ..Default::default()
    });

    cb.record_failure();
    cb.record_failure();
    assert_eq!(cb.get_state(), CircuitState::Closed);

    cb.record_failure();
    assert_eq!(cb.get_state(), CircuitState::Open);
    assert!(!cb.allow_request());
}

#[tokio::test]
async fn test_rate_limiter_blocks() {
    let limiter = RateLimiter::new(RateLimiterConfig {
        enabled: true,
        max_rows_per_second: 100,
        max_bytes_per_second: 10000,
        burst_multiplier: 1.0,  // No burst
    });

    // Exhaust tokens
    limiter.try_acquire(100, 10000);

    // Should fail immediately
    assert!(limiter.try_acquire(1, 1).is_none());

    // Wait for refill
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Should have ~10 tokens now
    assert!(limiter.try_acquire(5, 500).is_some());
}
```
