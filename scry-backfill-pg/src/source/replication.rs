//! PostgreSQL logical replication protocol handling.
//!
//! This module implements the streaming replication protocol for CDC:
//! - Replication connection management (replication=database)
//! - CREATE_REPLICATION_SLOT with snapshot export
//! - START_REPLICATION command
//! - XLogData and Primary Keepalive message handling
//! - Standby status feedback
//!
//! NOTE: Full CDC streaming requires low-level protocol access that tokio-postgres
//! doesn't directly expose. This implementation provides slot management and
//! a framework for CDC streaming. For production use, consider using the
//! `postgres_replication` crate or implementing a custom protocol handler.

use anyhow::{anyhow, Context, Result};
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{ChangeEvent, ReplicationPosition};
use std::time::{Duration, Instant};
use tokio_postgres::{NoTls, SimpleQueryMessage};
use tracing::{debug, info, warn};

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
/// This is a simplified implementation that provides the framework for CDC streaming.
/// Full implementation requires direct access to the PostgreSQL replication protocol.
pub struct ReplicationStream {
    /// pgoutput message decoder
    decoder: PgOutputDecoder,
    /// Last received LSN
    last_received_lsn: u64,
    /// Last processed LSN (for feedback)
    last_processed_lsn: u64,
    /// Last flushed LSN (for feedback)
    last_flushed_lsn: u64,
    /// Time of last keepalive
    last_keepalive: Instant,
    /// Interval for sending status updates
    status_interval: Duration,
    /// Whether the stream is running
    running: bool,
    /// Buffer for pending events
    pending_events: Vec<ChangeEvent>,
    /// Current position for emitted events
    current_position: ReplicationPosition,
    /// Configuration
    config: SourceConfig,
}

impl ReplicationStream {
    /// Start a replication stream from the given position.
    ///
    /// NOTE: This is a placeholder implementation. Full CDC streaming requires
    /// the replication protocol which uses COPY BOTH mode. Consider using
    /// the `postgres_replication` crate for production use.
    pub async fn start(
        config: &SourceConfig,
        from_position: ReplicationPosition,
    ) -> Result<Self> {
        info!(
            slot = %config.replication_slot,
            from_lsn = %from_position.to_pg_lsn(),
            "Initializing replication stream (framework only)"
        );

        Ok(Self {
            decoder: PgOutputDecoder::new(),
            last_received_lsn: from_position.value,
            last_processed_lsn: from_position.value,
            last_flushed_lsn: from_position.value,
            last_keepalive: Instant::now(),
            status_interval: Duration::from_secs(10),
            running: true,
            pending_events: Vec::new(),
            current_position: from_position,
            config: config.clone(),
        })
    }

    /// Create a replication slot with snapshot export.
    pub async fn create_slot(
        config: &SourceConfig,
        temporary: bool,
    ) -> Result<ReplicationSlotInfo> {
        let conn_str = format!("{} replication=database", config.connection_string());
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect for slot creation")?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "Slot creation connection closed");
            }
        });

        let temp_clause = if temporary { "TEMPORARY" } else { "" };
        let cmd = format!(
            "CREATE_REPLICATION_SLOT {} {} LOGICAL pgoutput EXPORT_SNAPSHOT",
            config.replication_slot,
            temp_clause
        );

        debug!(%cmd, "Creating replication slot");

        let results = client.simple_query(&cmd).await
            .context("Failed to create replication slot")?;

        // Parse response: slot_name, consistent_point, snapshot_name, output_plugin
        let mut slot_name = String::new();
        let mut consistent_point = ReplicationPosition::MIN;
        let mut snapshot_name = None;
        let mut output_plugin = String::new();

        for msg in results {
            if let SimpleQueryMessage::Row(row) = msg {
                if let Some(val) = row.try_get(0)? {
                    slot_name = val.to_string();
                }
                if let Some(val) = row.try_get(1)? {
                    consistent_point = ReplicationPosition::from_pg_lsn(val)
                        .ok_or_else(|| anyhow!("Invalid LSN: {}", val))?;
                }
                if let Some(val) = row.try_get(2)? {
                    snapshot_name = Some(val.to_string());
                }
                if let Some(val) = row.try_get(3)? {
                    output_plugin = val.to_string();
                }
            }
        }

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
            output_plugin,
        })
    }

    /// Drop a replication slot.
    pub async fn drop_slot(config: &SourceConfig) -> Result<()> {
        let conn_str = format!("{} replication=database", config.connection_string());
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect for slot drop")?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "Slot drop connection closed");
            }
        });

        let cmd = format!("DROP_REPLICATION_SLOT {}", config.replication_slot);
        client.simple_query(&cmd).await
            .context("Failed to drop replication slot")?;

        info!(slot = %config.replication_slot, "Dropped replication slot");
        Ok(())
    }

    /// Get the next ChangeEvent from the stream.
    ///
    /// NOTE: This is a placeholder. Full implementation requires the
    /// START_REPLICATION protocol which uses COPY BOTH mode.
    pub async fn next_event(&mut self) -> Result<Option<ChangeEvent>> {
        // First check for pending events
        if !self.pending_events.is_empty() {
            return Ok(Some(self.pending_events.remove(0)));
        }

        if !self.running {
            return Ok(None);
        }

        // Placeholder: In a full implementation, this would:
        // 1. Read from the replication stream
        // 2. Parse XLogData or keepalive messages
        // 3. Decode pgoutput messages
        // 4. Send status updates periodically

        // For now, return None to indicate no more events
        // Full implementation would block here waiting for replication data
        warn!("CDC streaming not fully implemented - replication protocol requires COPY BOTH mode");
        self.running = false;
        Ok(None)
    }

    /// Stop the replication stream.
    pub async fn stop(&mut self) -> Result<()> {
        self.running = false;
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
        }
    }

    /// Update the flushed LSN (for feedback to server).
    pub fn update_flushed_lsn(&mut self, lsn: u64) {
        if lsn > self.last_flushed_lsn {
            self.last_flushed_lsn = lsn;
        }
    }

    /// Decode raw pgoutput data into ChangeEvents.
    ///
    /// This can be used when receiving data through an external mechanism.
    pub fn decode_pgoutput_data(&mut self, data: &[u8]) -> Result<Vec<ChangeEvent>> {
        self.decoder.decode_to_events(data, self.current_position)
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
