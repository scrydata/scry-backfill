//! Metrics collection and exposition.

use std::sync::atomic::{AtomicU64, Ordering};

/// Core metrics for the backfill system.
#[derive(Debug, Default)]
pub struct Metrics {
    // Throughput metrics
    /// Total rows copied in snapshot.
    pub snapshot_rows_total: AtomicU64,
    /// Total tables completed in snapshot.
    pub snapshot_tables_completed: AtomicU64,
    /// CDC events applied by operation type.
    pub cdc_inserts: AtomicU64,
    pub cdc_updates: AtomicU64,
    pub cdc_deletes: AtomicU64,
    /// Events received from proxies.
    pub events_received_total: AtomicU64,

    // Error metrics
    /// Total errors by type.
    pub errors_total: AtomicU64,
    pub source_errors: AtomicU64,
    pub target_errors: AtomicU64,
    /// Retry attempts.
    pub retries_total: AtomicU64,
    pub retries_exhausted: AtomicU64,

    // Rate limiter metrics
    pub rate_limiter_wait_total_ms: AtomicU64,

    // DLQ metrics
    pub dlq_entries: AtomicU64,
    pub dlq_bytes: AtomicU64,
    pub dlq_entries_added: AtomicU64,
    pub dlq_entries_dropped: AtomicU64,
    pub dlq_entries_replayed: AtomicU64,
}

impl Metrics {
    /// Create a new metrics instance.
    pub fn new() -> Self {
        Self::default()
    }

    /// Increment snapshot rows counter.
    pub fn inc_snapshot_rows(&self, count: u64) {
        self.snapshot_rows_total.fetch_add(count, Ordering::Relaxed);
    }

    /// Increment CDC event counter.
    pub fn inc_cdc_event(&self, operation: &str) {
        match operation {
            "insert" | "INSERT" => self.cdc_inserts.fetch_add(1, Ordering::Relaxed),
            "update" | "UPDATE" => self.cdc_updates.fetch_add(1, Ordering::Relaxed),
            "delete" | "DELETE" => self.cdc_deletes.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }

    /// Increment error counter.
    pub fn inc_error(&self, source: &str) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
        match source {
            "source" => self.source_errors.fetch_add(1, Ordering::Relaxed),
            "target" => self.target_errors.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }

    /// Increment retry counter.
    pub fn inc_retry(&self) {
        self.retries_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a retry exhaustion.
    pub fn inc_retry_exhausted(&self) {
        self.retries_exhausted.fetch_add(1, Ordering::Relaxed);
    }

    /// Get total CDC events.
    pub fn cdc_events_total(&self) -> u64 {
        self.cdc_inserts.load(Ordering::Relaxed)
            + self.cdc_updates.load(Ordering::Relaxed)
            + self.cdc_deletes.load(Ordering::Relaxed)
    }

    /// Get snapshot as a map for exposition.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            snapshot_rows_total: self.snapshot_rows_total.load(Ordering::Relaxed),
            snapshot_tables_completed: self.snapshot_tables_completed.load(Ordering::Relaxed),
            cdc_inserts: self.cdc_inserts.load(Ordering::Relaxed),
            cdc_updates: self.cdc_updates.load(Ordering::Relaxed),
            cdc_deletes: self.cdc_deletes.load(Ordering::Relaxed),
            events_received_total: self.events_received_total.load(Ordering::Relaxed),
            errors_total: self.errors_total.load(Ordering::Relaxed),
            source_errors: self.source_errors.load(Ordering::Relaxed),
            target_errors: self.target_errors.load(Ordering::Relaxed),
            retries_total: self.retries_total.load(Ordering::Relaxed),
            retries_exhausted: self.retries_exhausted.load(Ordering::Relaxed),
            dlq_entries: self.dlq_entries.load(Ordering::Relaxed),
            dlq_bytes: self.dlq_bytes.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time snapshot of metrics.
#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub snapshot_rows_total: u64,
    pub snapshot_tables_completed: u64,
    pub cdc_inserts: u64,
    pub cdc_updates: u64,
    pub cdc_deletes: u64,
    pub events_received_total: u64,
    pub errors_total: u64,
    pub source_errors: u64,
    pub target_errors: u64,
    pub retries_total: u64,
    pub retries_exhausted: u64,
    pub dlq_entries: u64,
    pub dlq_bytes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_increment() {
        let metrics = Metrics::new();

        metrics.inc_snapshot_rows(100);
        metrics.inc_snapshot_rows(50);
        assert_eq!(metrics.snapshot_rows_total.load(Ordering::Relaxed), 150);

        metrics.inc_cdc_event("INSERT");
        metrics.inc_cdc_event("UPDATE");
        metrics.inc_cdc_event("INSERT");
        assert_eq!(metrics.cdc_events_total(), 3);
    }

    #[test]
    fn test_metrics_snapshot() {
        let metrics = Metrics::new();
        metrics.inc_snapshot_rows(100);
        metrics.inc_error("source");
        metrics.inc_error("target");

        let snap = metrics.snapshot();
        assert_eq!(snap.snapshot_rows_total, 100);
        assert_eq!(snap.errors_total, 2);
        assert_eq!(snap.source_errors, 1);
        assert_eq!(snap.target_errors, 1);
    }
}
