//! Metrics collection and exposition.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

/// Operational mode for the backfill system.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OperationalMode {
    /// System is idle
    Idle = 0,
    /// Running snapshot phase
    Snapshotting = 1,
    /// Running CDC streaming phase
    Streaming = 2,
    /// System encountered an error
    Error = 3,
    /// Graceful shutdown in progress
    ShuttingDown = 4,
}

impl From<u8> for OperationalMode {
    fn from(value: u8) -> Self {
        match value {
            0 => Self::Idle,
            1 => Self::Snapshotting,
            2 => Self::Streaming,
            3 => Self::Error,
            4 => Self::ShuttingDown,
            _ => Self::Idle,
        }
    }
}

/// Core metrics for the backfill system.
#[derive(Debug, Default)]
pub struct Metrics {
    // Mode tracking
    /// Current operational mode (0=Idle, 1=Snapshotting, 2=Streaming, 3=Error, 4=ShuttingDown)
    pub current_mode: AtomicU8,

    // Throughput metrics
    /// Total rows copied in snapshot.
    pub snapshot_rows_total: AtomicU64,
    /// Total tables completed in snapshot.
    pub snapshot_tables_completed: AtomicU64,
    /// CDC events applied by operation type.
    pub cdc_inserts: AtomicU64,
    pub cdc_updates: AtomicU64,
    pub cdc_deletes: AtomicU64,
    /// CDC Begin/Commit transaction markers
    pub cdc_begins: AtomicU64,
    pub cdc_commits: AtomicU64,
    /// Events received from proxies.
    pub events_received_total: AtomicU64,

    // CDC lag metrics
    /// CDC lag in bytes (current LSN - last applied LSN)
    pub cdc_lag_bytes: AtomicU64,
    /// CDC lag in milliseconds (estimated based on server timestamp)
    pub cdc_lag_ms: AtomicU64,

    // CDC throughput metrics (rolling window)
    /// CDC bytes processed per second (rolling average)
    pub cdc_bytes_per_second: AtomicU64,
    /// CDC events processed per second (rolling average)
    pub cdc_events_per_second: AtomicU64,

    // CDC LSN tracking
    /// Last received LSN from the replication stream
    pub cdc_last_received_lsn: AtomicU64,
    /// Last applied LSN (successfully written to target)
    pub cdc_last_applied_lsn: AtomicU64,
    /// Last flushed LSN (acknowledged to server)
    pub cdc_last_flushed_lsn: AtomicU64,

    // CDC stream health
    /// Keepalive messages received from server
    pub cdc_keepalives_received: AtomicU64,
    /// Keepalive/status messages sent to server
    pub cdc_keepalives_sent: AtomicU64,
    /// Number of times the CDC stream was restarted
    pub cdc_stream_restarts: AtomicU64,

    // CDC transaction tracking
    /// Total transactions processed
    pub cdc_transactions_total: AtomicU64,
    /// Currently open transactions (between Begin and Commit)
    pub cdc_transactions_open: AtomicU64,

    // WAL retention metrics
    /// WAL retention in bytes (diff between current LSN and slot restart LSN)
    pub wal_retention_bytes: AtomicU64,
    /// Disk usage percent on the source database server
    pub wal_disk_usage_percent: AtomicU8,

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

    // ---- Mode tracking ----

    /// Set the current operational mode.
    pub fn set_mode(&self, mode: OperationalMode) {
        self.current_mode.store(mode as u8, Ordering::Relaxed);
    }

    /// Get the current operational mode.
    pub fn get_mode(&self) -> OperationalMode {
        OperationalMode::from(self.current_mode.load(Ordering::Relaxed))
    }

    // ---- Snapshot metrics ----

    /// Increment snapshot rows counter.
    pub fn inc_snapshot_rows(&self, count: u64) {
        self.snapshot_rows_total.fetch_add(count, Ordering::Relaxed);
    }

    /// Increment snapshot tables completed.
    pub fn inc_snapshot_tables(&self) {
        self.snapshot_tables_completed.fetch_add(1, Ordering::Relaxed);
    }

    // ---- CDC event metrics ----

    /// Increment CDC event counter.
    pub fn inc_cdc_event(&self, operation: &str) {
        match operation {
            "insert" | "INSERT" | "Insert" => self.cdc_inserts.fetch_add(1, Ordering::Relaxed),
            "update" | "UPDATE" | "Update" => self.cdc_updates.fetch_add(1, Ordering::Relaxed),
            "delete" | "DELETE" | "Delete" => self.cdc_deletes.fetch_add(1, Ordering::Relaxed),
            "begin" | "BEGIN" | "Begin" => self.cdc_begins.fetch_add(1, Ordering::Relaxed),
            "commit" | "COMMIT" | "Commit" => self.cdc_commits.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }

    /// Get total CDC DML events (inserts + updates + deletes).
    pub fn cdc_events_total(&self) -> u64 {
        self.cdc_inserts.load(Ordering::Relaxed)
            + self.cdc_updates.load(Ordering::Relaxed)
            + self.cdc_deletes.load(Ordering::Relaxed)
    }

    // ---- CDC lag metrics ----

    /// Update CDC lag metrics.
    pub fn update_cdc_lag(&self, lag_bytes: u64, lag_ms: u64) {
        self.cdc_lag_bytes.store(lag_bytes, Ordering::Relaxed);
        self.cdc_lag_ms.store(lag_ms, Ordering::Relaxed);
    }

    /// Update CDC throughput metrics.
    pub fn update_cdc_throughput(&self, bytes_per_sec: u64, events_per_sec: u64) {
        self.cdc_bytes_per_second.store(bytes_per_sec, Ordering::Relaxed);
        self.cdc_events_per_second.store(events_per_sec, Ordering::Relaxed);
    }

    // ---- CDC LSN tracking ----

    /// Update CDC LSN positions.
    pub fn update_cdc_lsn(&self, received: u64, applied: u64, flushed: u64) {
        self.cdc_last_received_lsn.store(received, Ordering::Relaxed);
        self.cdc_last_applied_lsn.store(applied, Ordering::Relaxed);
        self.cdc_last_flushed_lsn.store(flushed, Ordering::Relaxed);
    }

    /// Update last received LSN only.
    pub fn update_received_lsn(&self, lsn: u64) {
        self.cdc_last_received_lsn.store(lsn, Ordering::Relaxed);
    }

    /// Update last applied LSN only.
    pub fn update_applied_lsn(&self, lsn: u64) {
        self.cdc_last_applied_lsn.store(lsn, Ordering::Relaxed);
    }

    // ---- CDC stream health ----

    /// Increment keepalive received counter.
    pub fn inc_keepalive_received(&self) {
        self.cdc_keepalives_received.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment keepalive sent counter.
    pub fn inc_keepalive_sent(&self) {
        self.cdc_keepalives_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment stream restart counter.
    pub fn inc_stream_restart(&self) {
        self.cdc_stream_restarts.fetch_add(1, Ordering::Relaxed);
    }

    // ---- CDC transaction tracking ----

    /// Record transaction begin.
    pub fn begin_transaction(&self) {
        self.cdc_transactions_open.fetch_add(1, Ordering::Relaxed);
    }

    /// Record transaction commit.
    pub fn commit_transaction(&self) {
        self.cdc_transactions_open.fetch_sub(1, Ordering::Relaxed);
        self.cdc_transactions_total.fetch_add(1, Ordering::Relaxed);
    }

    // ---- WAL retention metrics ----

    /// Update WAL retention metrics.
    pub fn update_wal_retention(&self, retention_bytes: u64, disk_usage_percent: u8) {
        self.wal_retention_bytes.store(retention_bytes, Ordering::Relaxed);
        self.wal_disk_usage_percent.store(disk_usage_percent, Ordering::Relaxed);
    }

    // ---- Error metrics ----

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

    // ---- Snapshot for exposition ----

    /// Get snapshot as a map for exposition.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            current_mode: self.current_mode.load(Ordering::Relaxed),
            snapshot_rows_total: self.snapshot_rows_total.load(Ordering::Relaxed),
            snapshot_tables_completed: self.snapshot_tables_completed.load(Ordering::Relaxed),
            cdc_inserts: self.cdc_inserts.load(Ordering::Relaxed),
            cdc_updates: self.cdc_updates.load(Ordering::Relaxed),
            cdc_deletes: self.cdc_deletes.load(Ordering::Relaxed),
            cdc_begins: self.cdc_begins.load(Ordering::Relaxed),
            cdc_commits: self.cdc_commits.load(Ordering::Relaxed),
            events_received_total: self.events_received_total.load(Ordering::Relaxed),
            cdc_lag_bytes: self.cdc_lag_bytes.load(Ordering::Relaxed),
            cdc_lag_ms: self.cdc_lag_ms.load(Ordering::Relaxed),
            cdc_bytes_per_second: self.cdc_bytes_per_second.load(Ordering::Relaxed),
            cdc_events_per_second: self.cdc_events_per_second.load(Ordering::Relaxed),
            cdc_last_received_lsn: self.cdc_last_received_lsn.load(Ordering::Relaxed),
            cdc_last_applied_lsn: self.cdc_last_applied_lsn.load(Ordering::Relaxed),
            cdc_last_flushed_lsn: self.cdc_last_flushed_lsn.load(Ordering::Relaxed),
            cdc_keepalives_received: self.cdc_keepalives_received.load(Ordering::Relaxed),
            cdc_keepalives_sent: self.cdc_keepalives_sent.load(Ordering::Relaxed),
            cdc_stream_restarts: self.cdc_stream_restarts.load(Ordering::Relaxed),
            cdc_transactions_total: self.cdc_transactions_total.load(Ordering::Relaxed),
            cdc_transactions_open: self.cdc_transactions_open.load(Ordering::Relaxed),
            wal_retention_bytes: self.wal_retention_bytes.load(Ordering::Relaxed),
            wal_disk_usage_percent: self.wal_disk_usage_percent.load(Ordering::Relaxed),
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
    // Mode
    pub current_mode: u8,

    // Snapshot
    pub snapshot_rows_total: u64,
    pub snapshot_tables_completed: u64,

    // CDC events
    pub cdc_inserts: u64,
    pub cdc_updates: u64,
    pub cdc_deletes: u64,
    pub cdc_begins: u64,
    pub cdc_commits: u64,
    pub events_received_total: u64,

    // CDC lag
    pub cdc_lag_bytes: u64,
    pub cdc_lag_ms: u64,

    // CDC throughput
    pub cdc_bytes_per_second: u64,
    pub cdc_events_per_second: u64,

    // CDC LSN tracking
    pub cdc_last_received_lsn: u64,
    pub cdc_last_applied_lsn: u64,
    pub cdc_last_flushed_lsn: u64,

    // CDC stream health
    pub cdc_keepalives_received: u64,
    pub cdc_keepalives_sent: u64,
    pub cdc_stream_restarts: u64,

    // CDC transactions
    pub cdc_transactions_total: u64,
    pub cdc_transactions_open: u64,

    // WAL retention
    pub wal_retention_bytes: u64,
    pub wal_disk_usage_percent: u8,

    // Errors
    pub errors_total: u64,
    pub source_errors: u64,
    pub target_errors: u64,
    pub retries_total: u64,
    pub retries_exhausted: u64,

    // DLQ
    pub dlq_entries: u64,
    pub dlq_bytes: u64,
}

impl MetricsSnapshot {
    /// Get the current operational mode.
    pub fn mode(&self) -> OperationalMode {
        OperationalMode::from(self.current_mode)
    }

    /// Get total CDC DML events.
    pub fn cdc_events_total(&self) -> u64 {
        self.cdc_inserts + self.cdc_updates + self.cdc_deletes
    }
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

    #[test]
    fn test_operational_mode() {
        let metrics = Metrics::new();

        assert_eq!(metrics.get_mode(), OperationalMode::Idle);

        metrics.set_mode(OperationalMode::Snapshotting);
        assert_eq!(metrics.get_mode(), OperationalMode::Snapshotting);

        metrics.set_mode(OperationalMode::Streaming);
        assert_eq!(metrics.get_mode(), OperationalMode::Streaming);

        let snap = metrics.snapshot();
        assert_eq!(snap.mode(), OperationalMode::Streaming);
    }

    #[test]
    fn test_cdc_lag_metrics() {
        let metrics = Metrics::new();

        metrics.update_cdc_lag(1000, 500);

        let snap = metrics.snapshot();
        assert_eq!(snap.cdc_lag_bytes, 1000);
        assert_eq!(snap.cdc_lag_ms, 500);
    }

    #[test]
    fn test_cdc_lsn_tracking() {
        let metrics = Metrics::new();

        metrics.update_cdc_lsn(100, 90, 80);

        let snap = metrics.snapshot();
        assert_eq!(snap.cdc_last_received_lsn, 100);
        assert_eq!(snap.cdc_last_applied_lsn, 90);
        assert_eq!(snap.cdc_last_flushed_lsn, 80);
    }

    #[test]
    fn test_transaction_tracking() {
        let metrics = Metrics::new();

        metrics.begin_transaction();
        metrics.begin_transaction();
        assert_eq!(metrics.cdc_transactions_open.load(Ordering::Relaxed), 2);

        metrics.commit_transaction();
        assert_eq!(metrics.cdc_transactions_open.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.cdc_transactions_total.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_wal_retention_metrics() {
        let metrics = Metrics::new();

        metrics.update_wal_retention(10_000_000_000, 75);

        let snap = metrics.snapshot();
        assert_eq!(snap.wal_retention_bytes, 10_000_000_000);
        assert_eq!(snap.wal_disk_usage_percent, 75);
    }

    #[test]
    fn test_cdc_event_types() {
        let metrics = Metrics::new();

        metrics.inc_cdc_event("begin");
        metrics.inc_cdc_event("INSERT");
        metrics.inc_cdc_event("Update");
        metrics.inc_cdc_event("DELETE");
        metrics.inc_cdc_event("commit");

        let snap = metrics.snapshot();
        assert_eq!(snap.cdc_inserts, 1);
        assert_eq!(snap.cdc_updates, 1);
        assert_eq!(snap.cdc_deletes, 1);
        assert_eq!(snap.cdc_begins, 1);
        assert_eq!(snap.cdc_commits, 1);
        assert_eq!(snap.cdc_events_total(), 3); // Only DML events
    }
}
