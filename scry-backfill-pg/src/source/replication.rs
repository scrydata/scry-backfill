//! PostgreSQL logical replication protocol handling.
//!
//! This module implements the streaming replication protocol for CDC:
//! - Replication connection management (replication=database)
//! - CREATE_REPLICATION_SLOT with snapshot export
//! - START_REPLICATION command
//! - XLogData and Primary Keepalive message handling
//! - Standby status feedback
//!
//! The implementation uses the CdcClient for actual replication protocol handling.

use anyhow::{anyhow, Context, Result};
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{ChangeEvent, ReplicationPosition};
use std::time::{Duration, Instant};
use tokio_postgres::NoTls;
use tracing::{debug, info, warn};

use super::cdc_client::{CdcClient, CdcClientConfig, ReplicationMessage};
use super::pgoutput::PgOutputDecoder;

/// Replication slot information returned after creation.
#[derive(Debug, Clone)]
pub struct ReplicationSlotInfo {
    /// Slot name
    pub slot_name: String,
    /// Consistent LSN point (where streaming should start)
    pub consistent_point: ReplicationPosition,
    /// Exported snapshot name (for consistent COPY)
    pub snapshot_name: Option<String>,
    /// Output plugin name
    pub output_plugin: String,
}

/// Replication stream that yields ChangeEvents.
///
/// Uses CdcClient for actual PostgreSQL replication protocol handling.
pub struct ReplicationStream {
    /// CDC client for replication protocol
    cdc_client: CdcClient,
    /// pgoutput message decoder (backup)
    _decoder: PgOutputDecoder,
    /// Last received LSN
    last_received_lsn: u64,
    /// Last processed LSN (for feedback)
    last_processed_lsn: u64,
    /// Last flushed LSN (for feedback)
    last_flushed_lsn: u64,
    /// Time of last keepalive received
    last_keepalive: Instant,
    /// Whether the stream is running
    running: bool,
    /// Buffer for pending events
    pending_events: Vec<ChangeEvent>,
    /// Current position for emitted events
    current_position: ReplicationPosition,
    /// Source configuration
    config: SourceConfig,
}

impl ReplicationStream {
    /// Start a replication stream from the given position.
    pub async fn start(
        config: &SourceConfig,
        from_position: ReplicationPosition,
    ) -> Result<Self> {
        info!(
            slot = %config.replication_slot,
            from_lsn = %from_position.to_pg_lsn(),
            "Starting replication stream"
        );

        // Create and connect CDC client
        let cdc_config = CdcClientConfig::from_source_config(config);
        let mut cdc_client = CdcClient::new(cdc_config);

        cdc_client.connect().await?;
        cdc_client.start_streaming(from_position.value).await?;

        Ok(Self {
            cdc_client,
            _decoder: PgOutputDecoder::new(),
            last_received_lsn: from_position.value,
            last_processed_lsn: from_position.value,
            last_flushed_lsn: from_position.value,
            last_keepalive: Instant::now(),
            running: true,
            pending_events: Vec::new(),
            current_position: from_position,
            config: config.clone(),
        })
    }

    /// Create a replication slot with snapshot export.
    ///
    /// Uses SQL functions (pg_create_logical_replication_slot) which work with
    /// standard connections. Note: Snapshot export requires a transaction.
    pub async fn create_slot(
        config: &SourceConfig,
        temporary: bool,
    ) -> Result<ReplicationSlotInfo> {
        let conn_str = config.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect for slot creation")?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "Slot creation connection closed");
            }
        });

        let slot_name = &config.replication_slot;
        let output_plugin = "pgoutput";

        // Use SQL function to create slot
        // pg_create_logical_replication_slot returns (slot_name, lsn)
        // Cast lsn to text because pg_lsn type isn't directly supported by tokio_postgres
        let query = if temporary {
            format!(
                "SELECT slot_name, lsn::text FROM pg_create_logical_replication_slot('{}', '{}', temporary => true)",
                slot_name, output_plugin
            )
        } else {
            format!(
                "SELECT slot_name, lsn::text FROM pg_create_logical_replication_slot('{}', '{}')",
                slot_name, output_plugin
            )
        };

        debug!(%query, "Creating replication slot via SQL function");

        let row = client.query_one(&query, &[]).await
            .context("Failed to create replication slot")?;

        let slot_name: String = row.get(0);
        let lsn: String = row.get(1);
        let consistent_point = ReplicationPosition::from_pg_lsn(&lsn)
            .ok_or_else(|| anyhow!("Invalid LSN: {}", lsn))?;

        // Snapshot export is not available via SQL function
        // It requires the replication protocol command
        let snapshot_name = None;

        info!(
            %slot_name,
            lsn = %consistent_point.to_pg_lsn(),
            snapshot = ?snapshot_name,
            "Created replication slot"
        );

        Ok(ReplicationSlotInfo {
            slot_name,
            consistent_point,
            snapshot_name,
            output_plugin: output_plugin.to_string(),
        })
    }

    /// Drop a replication slot.
    ///
    /// Uses SQL function (pg_drop_replication_slot) which works with standard connections.
    pub async fn drop_slot(config: &SourceConfig) -> Result<()> {
        let conn_str = config.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect for slot drop")?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "Slot drop connection closed");
            }
        });

        let query = format!("SELECT pg_drop_replication_slot('{}')", config.replication_slot);
        client.query(&query, &[]).await
            .context("Failed to drop replication slot")?;

        info!(slot = %config.replication_slot, "Dropped replication slot");
        Ok(())
    }

    /// Get the next ChangeEvent from the stream.
    pub async fn next_event(&mut self) -> Result<Option<ChangeEvent>> {
        // First check for pending events
        if !self.pending_events.is_empty() {
            return Ok(Some(self.pending_events.remove(0)));
        }

        if !self.running {
            return Ok(None);
        }

        // Receive next message from CDC client
        loop {
            match self.cdc_client.recv_message().await? {
                Some(ReplicationMessage::XLogData { start_lsn: _, end_lsn, server_time: _, data }) => {
                    // Decode pgoutput data into events
                    let events = self.cdc_client.decode_xlog_data(&data, end_lsn)?;

                    self.last_received_lsn = end_lsn;
                    self.current_position = ReplicationPosition::new(end_lsn);

                    if !events.is_empty() {
                        // Store pending events (except the first which we return)
                        self.pending_events = events;
                        return Ok(Some(self.pending_events.remove(0)));
                    }
                    // No events decoded, continue to next message
                }
                Some(ReplicationMessage::PrimaryKeepalive { end_lsn: _, server_time: _, reply_requested }) => {
                    self.last_keepalive = Instant::now();

                    if reply_requested {
                        self.cdc_client.send_status().await?;
                    }
                    // Continue to next message
                }
                None => {
                    // Timeout or no message - periodic status check already handled
                    // Return None to allow caller to do other work
                    return Ok(None);
                }
            }
        }
    }

    /// Stop the replication stream.
    pub async fn stop(&mut self) -> Result<()> {
        self.running = false;
        self.cdc_client.close().await?;

        info!(
            last_lsn = %ReplicationPosition::new(self.last_received_lsn).to_pg_lsn(),
            "Replication stream stopped"
        );
        Ok(())
    }

    /// Check if the stream is still running.
    pub fn is_running(&self) -> bool {
        self.running
    }

    /// Get the last received LSN.
    pub fn last_received_lsn(&self) -> ReplicationPosition {
        ReplicationPosition::new(self.last_received_lsn)
    }

    /// Get the last processed LSN.
    pub fn last_processed_lsn(&self) -> ReplicationPosition {
        ReplicationPosition::new(self.last_processed_lsn)
    }

    /// Update the processed LSN (for feedback to server).
    pub fn update_processed_lsn(&mut self, lsn: u64) {
        if lsn > self.last_processed_lsn {
            self.last_processed_lsn = lsn;
            self.cdc_client.update_processed_lsn(lsn);
        }
    }

    /// Update the flushed LSN (for feedback to server).
    pub fn update_flushed_lsn(&mut self, lsn: u64) {
        if lsn > self.last_flushed_lsn {
            self.last_flushed_lsn = lsn;
            self.cdc_client.update_flushed_lsn(lsn);
        }
    }

    /// Send status update to server.
    pub async fn send_status(&mut self) -> Result<()> {
        self.cdc_client.send_status().await
    }

    /// Time since last keepalive.
    pub fn time_since_keepalive(&self) -> Duration {
        self.last_keepalive.elapsed()
    }

    /// Get replication slot status.
    pub async fn get_slot_status(config: &SourceConfig) -> Result<Option<SlotStatus>> {
        get_slot_status(config).await
    }
}

/// Get replication slot status.
pub async fn get_slot_status(config: &SourceConfig) -> Result<Option<SlotStatus>> {
    let conn_str = config.connection_string();
    let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .context("Failed to connect for slot status")?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            warn!(error = %e, "Slot status connection closed");
        }
    });

    let row = client
        .query_opt(
            r#"
            SELECT slot_name, plugin, database, active, restart_lsn, confirmed_flush_lsn
            FROM pg_replication_slots
            WHERE slot_name = $1
            "#,
            &[&config.replication_slot],
        )
        .await
        .context("Failed to query slot status")?;

    match row {
        Some(row) => {
            let restart_lsn: Option<String> = row.get::<_, Option<&str>>(4).map(|s| s.to_string());
            let confirmed_lsn: Option<String> = row.get::<_, Option<&str>>(5).map(|s| s.to_string());

            Ok(Some(SlotStatus {
                slot_name: row.get::<_, &str>(0).to_string(),
                plugin: row.get::<_, &str>(1).to_string(),
                database: row.get::<_, Option<&str>>(2).map(|s| s.to_string()),
                active: row.get(3),
                restart_lsn: restart_lsn.and_then(|s| ReplicationPosition::from_pg_lsn(&s)),
                confirmed_flush_lsn: confirmed_lsn.and_then(|s| ReplicationPosition::from_pg_lsn(&s)),
            }))
        }
        None => Ok(None),
    }
}

/// Replication slot status information.
#[derive(Debug, Clone)]
pub struct SlotStatus {
    /// Slot name
    pub slot_name: String,
    /// Output plugin
    pub plugin: String,
    /// Database name
    pub database: Option<String>,
    /// Whether the slot is currently active
    pub active: bool,
    /// Oldest WAL needed by the slot
    pub restart_lsn: Option<ReplicationPosition>,
    /// Last LSN confirmed flushed by consumer
    pub confirmed_flush_lsn: Option<ReplicationPosition>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replication_position_roundtrip() {
        let lsn = "0/16B9188";
        let pos = ReplicationPosition::from_pg_lsn(lsn).unwrap();
        assert_eq!(pos.to_pg_lsn(), lsn);
    }

    #[test]
    fn test_replication_position_ordering() {
        let pos1 = ReplicationPosition::from_pg_lsn("0/1000").unwrap();
        let pos2 = ReplicationPosition::from_pg_lsn("0/2000").unwrap();
        assert!(pos1 < pos2);
    }
}
