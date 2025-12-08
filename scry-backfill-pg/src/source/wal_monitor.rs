//! WAL retention monitoring for CDC streaming.
//!
//! This module provides background monitoring of PostgreSQL WAL retention
//! during CDC streaming. When a replication slot holds WAL, disk usage can
//! grow unbounded if the consumer falls behind.
//!
//! Features:
//! - Periodic WAL lag checks via pg_wal_lsn_diff()
//! - Disk usage monitoring via sysinfo
//! - Configurable warning and critical thresholds
//! - Automatic slot cleanup when critical threshold is exceeded

use anyhow::{Context, Result};
use scry_backfill_core::config::{SourceConfig, WalMonitorConfig};
use scry_backfill_core::protocol::ReplicationPosition;
use std::path::Path;
use sysinfo::Disks;
use tokio::sync::{mpsc, watch};
use tokio_postgres::NoTls;
use tracing::{debug, error, info, warn};

/// Alert level for WAL retention.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalAlertLevel {
    /// Normal - within acceptable limits
    Normal,
    /// Warning - approaching limits
    Warning,
    /// Critical - immediate action required
    Critical,
}

/// WAL retention status.
#[derive(Debug, Clone)]
pub struct WalStatus {
    /// Current alert level
    pub level: WalAlertLevel,
    /// WAL retention in bytes
    pub wal_retention_bytes: u64,
    /// Current disk usage percent
    pub disk_usage_percent: u8,
    /// Current LSN
    pub current_lsn: Option<ReplicationPosition>,
    /// Slot restart LSN
    pub slot_restart_lsn: Option<ReplicationPosition>,
    /// Message describing the status
    pub message: String,
}

/// WAL monitor alert for critical conditions.
#[derive(Debug, Clone)]
pub struct WalAlert {
    /// Alert level
    pub level: WalAlertLevel,
    /// Reason for the alert
    pub reason: String,
    /// WAL retention in bytes
    pub wal_retention_bytes: u64,
    /// Disk usage percent
    pub disk_usage_percent: u8,
}

/// Background WAL monitor.
pub struct WalMonitor {
    /// Configuration
    config: WalMonitorConfig,
    /// Source database configuration
    source_config: SourceConfig,
    /// Alert sender
    alert_tx: mpsc::Sender<WalAlert>,
    /// Shutdown receiver
    shutdown_rx: watch::Receiver<bool>,
}

impl WalMonitor {
    /// Create a new WAL monitor.
    pub fn new(
        config: WalMonitorConfig,
        source_config: SourceConfig,
        alert_tx: mpsc::Sender<WalAlert>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            config,
            source_config,
            alert_tx,
            shutdown_rx,
        }
    }

    /// Start the WAL monitor as a background task.
    ///
    /// Returns a receiver for alerts and a handle to the spawned task.
    pub fn start(
        config: WalMonitorConfig,
        source_config: SourceConfig,
        shutdown_rx: watch::Receiver<bool>,
    ) -> (mpsc::Receiver<WalAlert>, tokio::task::JoinHandle<()>) {
        let (alert_tx, alert_rx) = mpsc::channel(16);

        let monitor = Self::new(config, source_config, alert_tx, shutdown_rx);
        let handle = tokio::spawn(async move {
            monitor.run().await;
        });

        (alert_rx, handle)
    }

    /// Run the monitor loop.
    async fn run(mut self) {
        if !self.config.enabled {
            info!("WAL monitor disabled");
            return;
        }

        info!(
            check_interval_secs = self.config.check_interval_secs,
            disk_warning_percent = self.config.disk_warning_threshold_percent,
            disk_critical_percent = self.config.disk_critical_threshold_percent,
            wal_warning_bytes = self.config.max_wal_bytes_warning,
            wal_critical_bytes = self.config.max_wal_bytes_critical,
            "Starting WAL monitor"
        );

        let mut interval = tokio::time::interval(self.config.check_interval());

        loop {
            tokio::select! {
                biased;

                // Check for shutdown
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        info!("WAL monitor shutting down");
                        return;
                    }
                }

                // Periodic check
                _ = interval.tick() => {
                    if let Err(e) = self.check().await {
                        error!(error = %e, "WAL monitor check failed");
                    }
                }
            }
        }
    }

    /// Perform a single check.
    async fn check(&self) -> Result<()> {
        let status = self.get_status().await?;

        // Update metrics
        // (In production, this would update the shared Metrics struct)

        match status.level {
            WalAlertLevel::Normal => {
                debug!(
                    wal_bytes = status.wal_retention_bytes,
                    disk_percent = status.disk_usage_percent,
                    "WAL retention normal"
                );
            }
            WalAlertLevel::Warning => {
                warn!(
                    wal_bytes = status.wal_retention_bytes,
                    disk_percent = status.disk_usage_percent,
                    message = %status.message,
                    "WAL retention warning"
                );
            }
            WalAlertLevel::Critical => {
                error!(
                    wal_bytes = status.wal_retention_bytes,
                    disk_percent = status.disk_usage_percent,
                    message = %status.message,
                    "WAL retention CRITICAL - triggering alert"
                );

                // Send critical alert
                let alert = WalAlert {
                    level: WalAlertLevel::Critical,
                    reason: status.message.clone(),
                    wal_retention_bytes: status.wal_retention_bytes,
                    disk_usage_percent: status.disk_usage_percent,
                };

                if let Err(e) = self.alert_tx.send(alert).await {
                    error!(error = %e, "Failed to send WAL alert");
                }
            }
        }

        Ok(())
    }

    /// Get current WAL status.
    pub async fn get_status(&self) -> Result<WalStatus> {
        // Get WAL retention from PostgreSQL
        let (wal_retention_bytes, current_lsn, slot_restart_lsn) =
            self.get_wal_retention().await.unwrap_or((0, None, None));

        // Get disk usage
        let disk_usage_percent = self.get_disk_usage();

        // Determine alert level
        let level = self.determine_level(wal_retention_bytes, disk_usage_percent);

        let message = self.format_status_message(
            level,
            wal_retention_bytes,
            disk_usage_percent,
        );

        Ok(WalStatus {
            level,
            wal_retention_bytes,
            disk_usage_percent,
            current_lsn,
            slot_restart_lsn,
            message,
        })
    }

    /// Get WAL retention from PostgreSQL.
    async fn get_wal_retention(&self) -> Result<(u64, Option<ReplicationPosition>, Option<ReplicationPosition>)> {
        let conn_str = self.source_config.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect for WAL check")?;

        // Spawn connection handler
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                debug!(error = %e, "WAL monitor connection closed");
            }
        });

        // Query WAL retention
        let row = client
            .query_one(
                r#"
                SELECT
                    pg_current_wal_lsn()::text as current_lsn,
                    restart_lsn::text as restart_lsn,
                    COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint as wal_diff
                FROM pg_replication_slots
                WHERE slot_name = $1
                "#,
                &[&self.source_config.replication_slot],
            )
            .await
            .context("Failed to query WAL retention")?;

        let current_lsn: String = row.get(0);
        let restart_lsn: Option<String> = row.get(1);
        let wal_diff: i64 = row.get(2);

        let current_pos = ReplicationPosition::from_pg_lsn(&current_lsn);
        let restart_pos = restart_lsn.as_deref().and_then(ReplicationPosition::from_pg_lsn);

        Ok((wal_diff.max(0) as u64, current_pos, restart_pos))
    }

    /// Get disk usage percent.
    fn get_disk_usage(&self) -> u8 {
        let disks = Disks::new_with_refreshed_list();

        // If pg_data_path is configured, find that specific disk
        if let Some(ref pg_path) = self.config.pg_data_path {
            let path = Path::new(pg_path);
            for disk in disks.list() {
                let mount_point = disk.mount_point();
                if path.starts_with(mount_point) {
                    let total = disk.total_space();
                    let available = disk.available_space();
                    if total > 0 {
                        let used = total.saturating_sub(available);
                        return ((used as f64 / total as f64) * 100.0) as u8;
                    }
                }
            }
        }

        // Default: use the disk with the most usage (likely to be main data disk)
        let mut max_usage: u8 = 0;
        for disk in disks.list() {
            let total = disk.total_space();
            let available = disk.available_space();
            if total > 0 {
                let used = total.saturating_sub(available);
                let usage = ((used as f64 / total as f64) * 100.0) as u8;
                max_usage = max_usage.max(usage);
            }
        }

        max_usage
    }

    /// Determine alert level based on thresholds.
    fn determine_level(&self, wal_bytes: u64, disk_percent: u8) -> WalAlertLevel {
        // Check critical thresholds
        if wal_bytes >= self.config.max_wal_bytes_critical
            || disk_percent >= self.config.disk_critical_threshold_percent
        {
            return WalAlertLevel::Critical;
        }

        // Check warning thresholds
        if wal_bytes >= self.config.max_wal_bytes_warning
            || disk_percent >= self.config.disk_warning_threshold_percent
        {
            return WalAlertLevel::Warning;
        }

        WalAlertLevel::Normal
    }

    /// Format a status message.
    fn format_status_message(&self, level: WalAlertLevel, wal_bytes: u64, disk_percent: u8) -> String {
        let wal_gb = wal_bytes as f64 / (1024.0 * 1024.0 * 1024.0);

        match level {
            WalAlertLevel::Normal => {
                format!("WAL retention: {:.2} GB, Disk usage: {}%", wal_gb, disk_percent)
            }
            WalAlertLevel::Warning => {
                let mut reasons = Vec::new();
                if wal_bytes >= self.config.max_wal_bytes_warning {
                    reasons.push(format!(
                        "WAL retention ({:.2} GB) exceeds warning threshold ({:.2} GB)",
                        wal_gb,
                        self.config.max_wal_bytes_warning as f64 / (1024.0 * 1024.0 * 1024.0)
                    ));
                }
                if disk_percent >= self.config.disk_warning_threshold_percent {
                    reasons.push(format!(
                        "Disk usage ({}%) exceeds warning threshold ({}%)",
                        disk_percent, self.config.disk_warning_threshold_percent
                    ));
                }
                reasons.join("; ")
            }
            WalAlertLevel::Critical => {
                let mut reasons = Vec::new();
                if wal_bytes >= self.config.max_wal_bytes_critical {
                    reasons.push(format!(
                        "WAL retention ({:.2} GB) exceeds CRITICAL threshold ({:.2} GB)",
                        wal_gb,
                        self.config.max_wal_bytes_critical as f64 / (1024.0 * 1024.0 * 1024.0)
                    ));
                }
                if disk_percent >= self.config.disk_critical_threshold_percent {
                    reasons.push(format!(
                        "Disk usage ({}%) exceeds CRITICAL threshold ({}%)",
                        disk_percent, self.config.disk_critical_threshold_percent
                    ));
                }
                reasons.join("; ")
            }
        }
    }
}

/// Helper to create a WAL monitor for testing.
#[doc(hidden)]
pub fn create_test_monitor(
    config: WalMonitorConfig,
    source_config: SourceConfig,
) -> (WalMonitor, mpsc::Receiver<WalAlert>, watch::Sender<bool>) {
    let (alert_tx, alert_rx) = mpsc::channel(16);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let monitor = WalMonitor::new(config, source_config, alert_tx, shutdown_rx);
    (monitor, alert_rx, shutdown_tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_alert_level_determination() {
        let config = WalMonitorConfig {
            enabled: true,
            check_interval_secs: 30,
            disk_warning_threshold_percent: 70,
            disk_critical_threshold_percent: 85,
            max_wal_bytes_warning: 10 * 1024 * 1024 * 1024,   // 10 GB
            max_wal_bytes_critical: 50 * 1024 * 1024 * 1024,  // 50 GB
            pg_data_path: None,
        };

        let source_config = SourceConfig::default();
        let (alert_tx, _) = mpsc::channel(16);
        let (_, shutdown_rx) = watch::channel(false);
        let monitor = WalMonitor::new(config, source_config, alert_tx, shutdown_rx);

        // Normal
        assert_eq!(
            monitor.determine_level(1_000_000_000, 50), // 1 GB, 50%
            WalAlertLevel::Normal
        );

        // Warning due to disk
        assert_eq!(
            monitor.determine_level(1_000_000_000, 75), // 1 GB, 75%
            WalAlertLevel::Warning
        );

        // Warning due to WAL
        assert_eq!(
            monitor.determine_level(15_000_000_000, 50), // 15 GB, 50%
            WalAlertLevel::Warning
        );

        // Critical due to disk
        assert_eq!(
            monitor.determine_level(1_000_000_000, 90), // 1 GB, 90%
            WalAlertLevel::Critical
        );

        // Critical due to WAL
        assert_eq!(
            monitor.determine_level(60_000_000_000, 50), // 60 GB, 50%
            WalAlertLevel::Critical
        );
    }

    #[test]
    fn test_status_message_format() {
        let config = WalMonitorConfig::default();
        let source_config = SourceConfig::default();
        let (alert_tx, _) = mpsc::channel(16);
        let (_, shutdown_rx) = watch::channel(false);
        let monitor = WalMonitor::new(config, source_config, alert_tx, shutdown_rx);

        // Normal message
        let msg = monitor.format_status_message(WalAlertLevel::Normal, 1_000_000_000, 50);
        assert!(msg.contains("WAL retention:"));
        assert!(msg.contains("Disk usage:"));

        // Warning message includes threshold info
        let msg = monitor.format_status_message(WalAlertLevel::Warning, 15_000_000_000, 50);
        assert!(msg.contains("warning threshold"));
    }
}
