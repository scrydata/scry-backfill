//! Metrics collection for the test receiver.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Create a latency histogram with safe fallback.
/// This function never panics - it falls back to simpler histograms if needed.
fn create_latency_histogram() -> hdrhistogram::Histogram<u64> {
    // Try sigfig=3 first for good precision
    if let Ok(h) = hdrhistogram::Histogram::new(3) {
        return h;
    }
    // Fall back to sigfig=1 if that fails
    if let Ok(h) = hdrhistogram::Histogram::new(1) {
        return h;
    }
    // Last resort: create a histogram with minimal bounds
    // This should never fail with these parameters
    hdrhistogram::Histogram::new_with_bounds(1, 3_600_000_000, 1)
        .unwrap_or_else(|_| {
            // If even this fails, create an empty histogram-like structure
            // by using the absolute minimum configuration
            #[allow(clippy::unwrap_used)]
            hdrhistogram::Histogram::new(0).unwrap()
        })
}

/// Metrics collected by the test receiver.
pub struct ReceiverMetrics {
    // Request counters
    requests_total: AtomicU64,
    requests_streaming: AtomicU64,
    requests_single_batch: AtomicU64,

    // Event counters
    events_received: AtomicU64,
    batches_received: AtomicU64,
    bytes_received: AtomicU64,

    // Write counters
    parquet_files_written: AtomicU64,
    parquet_bytes_written: AtomicU64,

    // Error counters
    auth_failures: AtomicU64,
    deserialization_errors: AtomicU64,
    verification_warnings: AtomicU64,
    write_errors: AtomicU64,

    // Verification counters
    sequence_gaps: AtomicU64,
    sequence_duplicates: AtomicU64,
    schema_drifts: AtomicU64,

    // Latency histograms (microseconds)
    request_latency_us: Mutex<hdrhistogram::Histogram<u64>>,
    write_latency_us: Mutex<hdrhistogram::Histogram<u64>>,

    // Throughput tracking
    last_throughput_update: Mutex<Instant>,
    events_since_last_update: AtomicU64,
    bytes_since_last_update: AtomicU64,
    current_events_per_second: AtomicU64,
    current_bytes_per_second: AtomicU64,

    // Active connections
    active_streams: AtomicU64,
}

impl ReceiverMetrics {
    /// Create a new metrics instance.
    pub fn new() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            requests_streaming: AtomicU64::new(0),
            requests_single_batch: AtomicU64::new(0),
            events_received: AtomicU64::new(0),
            batches_received: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            parquet_files_written: AtomicU64::new(0),
            parquet_bytes_written: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            deserialization_errors: AtomicU64::new(0),
            verification_warnings: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            sequence_gaps: AtomicU64::new(0),
            sequence_duplicates: AtomicU64::new(0),
            schema_drifts: AtomicU64::new(0),
            request_latency_us: Mutex::new(create_latency_histogram()),
            write_latency_us: Mutex::new(create_latency_histogram()),
            last_throughput_update: Mutex::new(Instant::now()),
            events_since_last_update: AtomicU64::new(0),
            bytes_since_last_update: AtomicU64::new(0),
            current_events_per_second: AtomicU64::new(0),
            current_bytes_per_second: AtomicU64::new(0),
            active_streams: AtomicU64::new(0),
        }
    }

    /// Record a request.
    pub fn record_request(&self, duration: Duration, events: usize, bytes: u64, is_streaming: bool) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        if is_streaming {
            self.requests_streaming.fetch_add(1, Ordering::Relaxed);
        } else {
            self.requests_single_batch.fetch_add(1, Ordering::Relaxed);
        }
        self.events_received.fetch_add(events as u64, Ordering::Relaxed);
        self.bytes_received.fetch_add(bytes, Ordering::Relaxed);

        // Update latency histogram
        {
            let mut hist = self.request_latency_us.lock();
            let _ = hist.record(duration.as_micros() as u64);
        }

        // Update throughput tracking
        self.events_since_last_update.fetch_add(events as u64, Ordering::Relaxed);
        self.bytes_since_last_update.fetch_add(bytes, Ordering::Relaxed);
        self.maybe_update_throughput();
    }

    /// Record a batch received.
    pub fn record_batch(&self, events: usize, bytes: u64) {
        self.batches_received.fetch_add(1, Ordering::Relaxed);
        self.events_received.fetch_add(events as u64, Ordering::Relaxed);
        self.bytes_received.fetch_add(bytes, Ordering::Relaxed);

        self.events_since_last_update.fetch_add(events as u64, Ordering::Relaxed);
        self.bytes_since_last_update.fetch_add(bytes, Ordering::Relaxed);
        self.maybe_update_throughput();
    }

    /// Record Parquet file written.
    pub fn record_parquet_write(&self, bytes: u64, duration: Duration) {
        self.parquet_files_written.fetch_add(1, Ordering::Relaxed);
        self.parquet_bytes_written.fetch_add(bytes, Ordering::Relaxed);

        let mut hist = self.write_latency_us.lock();
        let _ = hist.record(duration.as_micros() as u64);
    }

    /// Increment auth failures.
    pub fn inc_auth_failure(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment deserialization errors.
    pub fn inc_deserialization_error(&self) {
        self.deserialization_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment verification warnings.
    pub fn inc_verification_warning(&self) {
        self.verification_warnings.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment write errors.
    pub fn inc_write_error(&self) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment sequence gap count.
    pub fn inc_sequence_gap(&self) {
        self.sequence_gaps.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment sequence duplicate count.
    pub fn inc_sequence_duplicate(&self) {
        self.sequence_duplicates.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment schema drift count.
    pub fn inc_schema_drift(&self) {
        self.schema_drifts.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment active stream count.
    pub fn inc_active_streams(&self) {
        self.active_streams.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement active stream count.
    pub fn dec_active_streams(&self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
    }

    /// Update throughput metrics if enough time has passed.
    fn maybe_update_throughput(&self) {
        let mut last_update = self.last_throughput_update.lock();
        let elapsed = last_update.elapsed();

        if elapsed >= Duration::from_secs(1) {
            let events = self.events_since_last_update.swap(0, Ordering::Relaxed);
            let bytes = self.bytes_since_last_update.swap(0, Ordering::Relaxed);

            let secs = elapsed.as_secs_f64();
            self.current_events_per_second.store((events as f64 / secs) as u64, Ordering::Relaxed);
            self.current_bytes_per_second.store((bytes as f64 / secs) as u64, Ordering::Relaxed);

            *last_update = Instant::now();
        }
    }

    /// Get a snapshot of current metrics.
    pub fn snapshot(&self) -> ReceiverMetricsSnapshot {
        let request_hist = self.request_latency_us.lock();
        let write_hist = self.write_latency_us.lock();

        ReceiverMetricsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_streaming: self.requests_streaming.load(Ordering::Relaxed),
            requests_single_batch: self.requests_single_batch.load(Ordering::Relaxed),
            events_received: self.events_received.load(Ordering::Relaxed),
            batches_received: self.batches_received.load(Ordering::Relaxed),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            parquet_files_written: self.parquet_files_written.load(Ordering::Relaxed),
            parquet_bytes_written: self.parquet_bytes_written.load(Ordering::Relaxed),
            auth_failures: self.auth_failures.load(Ordering::Relaxed),
            deserialization_errors: self.deserialization_errors.load(Ordering::Relaxed),
            verification_warnings: self.verification_warnings.load(Ordering::Relaxed),
            write_errors: self.write_errors.load(Ordering::Relaxed),
            sequence_gaps: self.sequence_gaps.load(Ordering::Relaxed),
            sequence_duplicates: self.sequence_duplicates.load(Ordering::Relaxed),
            schema_drifts: self.schema_drifts.load(Ordering::Relaxed),
            request_latency_p50_us: request_hist.value_at_quantile(0.50),
            request_latency_p95_us: request_hist.value_at_quantile(0.95),
            request_latency_p99_us: request_hist.value_at_quantile(0.99),
            write_latency_p50_us: write_hist.value_at_quantile(0.50),
            write_latency_p95_us: write_hist.value_at_quantile(0.95),
            write_latency_p99_us: write_hist.value_at_quantile(0.99),
            events_per_second: self.current_events_per_second.load(Ordering::Relaxed),
            bytes_per_second: self.current_bytes_per_second.load(Ordering::Relaxed),
            active_streams: self.active_streams.load(Ordering::Relaxed),
        }
    }
}

impl Default for ReceiverMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Snapshot of receiver metrics.
#[derive(Debug, Clone)]
pub struct ReceiverMetricsSnapshot {
    pub requests_total: u64,
    pub requests_streaming: u64,
    pub requests_single_batch: u64,
    pub events_received: u64,
    pub batches_received: u64,
    pub bytes_received: u64,
    pub parquet_files_written: u64,
    pub parquet_bytes_written: u64,
    pub auth_failures: u64,
    pub deserialization_errors: u64,
    pub verification_warnings: u64,
    pub write_errors: u64,
    pub sequence_gaps: u64,
    pub sequence_duplicates: u64,
    pub schema_drifts: u64,
    pub request_latency_p50_us: u64,
    pub request_latency_p95_us: u64,
    pub request_latency_p99_us: u64,
    pub write_latency_p50_us: u64,
    pub write_latency_p95_us: u64,
    pub write_latency_p99_us: u64,
    pub events_per_second: u64,
    pub bytes_per_second: u64,
    pub active_streams: u64,
}

/// Format metrics as Prometheus text exposition format.
pub fn format_prometheus(snap: &ReceiverMetricsSnapshot) -> String {
    let mut out = String::with_capacity(4096);

    // Request counters
    out.push_str("# HELP scry_receiver_requests_total Total HTTP requests received\n");
    out.push_str("# TYPE scry_receiver_requests_total counter\n");
    out.push_str(&format!("scry_receiver_requests_total {}\n\n", snap.requests_total));

    out.push_str("# HELP scry_receiver_requests Requests by type\n");
    out.push_str("# TYPE scry_receiver_requests counter\n");
    out.push_str(&format!("scry_receiver_requests{{type=\"streaming\"}} {}\n", snap.requests_streaming));
    out.push_str(&format!("scry_receiver_requests{{type=\"single_batch\"}} {}\n\n", snap.requests_single_batch));

    // Event counters
    out.push_str("# HELP scry_receiver_events_total Total events received\n");
    out.push_str("# TYPE scry_receiver_events_total counter\n");
    out.push_str(&format!("scry_receiver_events_total {}\n\n", snap.events_received));

    out.push_str("# HELP scry_receiver_batches_total Total batches received\n");
    out.push_str("# TYPE scry_receiver_batches_total counter\n");
    out.push_str(&format!("scry_receiver_batches_total {}\n\n", snap.batches_received));

    out.push_str("# HELP scry_receiver_bytes_total Total bytes received\n");
    out.push_str("# TYPE scry_receiver_bytes_total counter\n");
    out.push_str(&format!("scry_receiver_bytes_total {}\n\n", snap.bytes_received));

    // Parquet write counters
    out.push_str("# HELP scry_receiver_parquet_files_total Total Parquet files written\n");
    out.push_str("# TYPE scry_receiver_parquet_files_total counter\n");
    out.push_str(&format!("scry_receiver_parquet_files_total {}\n\n", snap.parquet_files_written));

    out.push_str("# HELP scry_receiver_parquet_bytes_total Total Parquet bytes written\n");
    out.push_str("# TYPE scry_receiver_parquet_bytes_total counter\n");
    out.push_str(&format!("scry_receiver_parquet_bytes_total {}\n\n", snap.parquet_bytes_written));

    // Error counters
    out.push_str("# HELP scry_receiver_errors_total Errors by type\n");
    out.push_str("# TYPE scry_receiver_errors_total counter\n");
    out.push_str(&format!("scry_receiver_errors_total{{type=\"auth\"}} {}\n", snap.auth_failures));
    out.push_str(&format!("scry_receiver_errors_total{{type=\"deserialization\"}} {}\n", snap.deserialization_errors));
    out.push_str(&format!("scry_receiver_errors_total{{type=\"verification\"}} {}\n", snap.verification_warnings));
    out.push_str(&format!("scry_receiver_errors_total{{type=\"write\"}} {}\n\n", snap.write_errors));

    // Verification counters
    out.push_str("# HELP scry_receiver_verification_issues Verification issues by type\n");
    out.push_str("# TYPE scry_receiver_verification_issues counter\n");
    out.push_str(&format!("scry_receiver_verification_issues{{type=\"sequence_gap\"}} {}\n", snap.sequence_gaps));
    out.push_str(&format!("scry_receiver_verification_issues{{type=\"sequence_duplicate\"}} {}\n", snap.sequence_duplicates));
    out.push_str(&format!("scry_receiver_verification_issues{{type=\"schema_drift\"}} {}\n\n", snap.schema_drifts));

    // Latency histograms
    out.push_str("# HELP scry_receiver_request_latency_us Request latency in microseconds\n");
    out.push_str("# TYPE scry_receiver_request_latency_us summary\n");
    out.push_str(&format!("scry_receiver_request_latency_us{{quantile=\"0.5\"}} {}\n", snap.request_latency_p50_us));
    out.push_str(&format!("scry_receiver_request_latency_us{{quantile=\"0.95\"}} {}\n", snap.request_latency_p95_us));
    out.push_str(&format!("scry_receiver_request_latency_us{{quantile=\"0.99\"}} {}\n\n", snap.request_latency_p99_us));

    out.push_str("# HELP scry_receiver_write_latency_us Parquet write latency in microseconds\n");
    out.push_str("# TYPE scry_receiver_write_latency_us summary\n");
    out.push_str(&format!("scry_receiver_write_latency_us{{quantile=\"0.5\"}} {}\n", snap.write_latency_p50_us));
    out.push_str(&format!("scry_receiver_write_latency_us{{quantile=\"0.95\"}} {}\n", snap.write_latency_p95_us));
    out.push_str(&format!("scry_receiver_write_latency_us{{quantile=\"0.99\"}} {}\n\n", snap.write_latency_p99_us));

    // Throughput gauges
    out.push_str("# HELP scry_receiver_events_per_second Current events per second\n");
    out.push_str("# TYPE scry_receiver_events_per_second gauge\n");
    out.push_str(&format!("scry_receiver_events_per_second {}\n\n", snap.events_per_second));

    out.push_str("# HELP scry_receiver_bytes_per_second Current bytes per second\n");
    out.push_str("# TYPE scry_receiver_bytes_per_second gauge\n");
    out.push_str(&format!("scry_receiver_bytes_per_second {}\n\n", snap.bytes_per_second));

    // Active streams gauge
    out.push_str("# HELP scry_receiver_active_streams Number of active streaming connections\n");
    out.push_str("# TYPE scry_receiver_active_streams gauge\n");
    out.push_str(&format!("scry_receiver_active_streams {}\n", snap.active_streams));

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_new() {
        let metrics = ReceiverMetrics::new();
        let snap = metrics.snapshot();
        assert_eq!(snap.requests_total, 0);
        assert_eq!(snap.events_received, 0);
    }

    #[test]
    fn test_record_request() {
        let metrics = ReceiverMetrics::new();
        metrics.record_request(Duration::from_millis(10), 100, 1000, true);
        let snap = metrics.snapshot();
        assert_eq!(snap.requests_total, 1);
        assert_eq!(snap.requests_streaming, 1);
        assert_eq!(snap.events_received, 100);
        assert_eq!(snap.bytes_received, 1000);
    }

    #[test]
    fn test_prometheus_format() {
        let metrics = ReceiverMetrics::new();
        metrics.record_request(Duration::from_millis(10), 100, 1000, false);
        metrics.inc_auth_failure();
        let snap = metrics.snapshot();
        let output = format_prometheus(&snap);

        assert!(output.contains("scry_receiver_requests_total 1"));
        assert!(output.contains("scry_receiver_events_total 100"));
        assert!(output.contains("scry_receiver_errors_total{type=\"auth\"} 1"));
    }
}
