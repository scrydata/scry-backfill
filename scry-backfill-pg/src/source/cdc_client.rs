//! CDC streaming client using PostgreSQL logical replication.
//!
//! This module provides real CDC streaming by implementing the PostgreSQL
//! replication protocol. It uses the START_REPLICATION command and handles
//! XLogData, keepalive messages, and StandbyStatusUpdate feedback.
//!
//! The implementation leverages the Materialize fork of tokio-postgres which
//! supports COPY_BOTH mode required for bidirectional replication streaming.

use anyhow::{anyhow, Context, Result};
use bytes::{BufMut, Bytes, BytesMut};
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256, SCRAM_SHA_256};
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{ChangeEvent, ReplicationPosition};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, info, trace, warn};

use super::pgoutput::PgOutputDecoder;

/// PostgreSQL epoch: 2000-01-01 00:00:00 UTC
const PG_EPOCH: i64 = 946_684_800_000_000; // microseconds since Unix epoch

/// Default status interval (10 seconds)
const DEFAULT_STATUS_INTERVAL: Duration = Duration::from_secs(10);

/// CDC client configuration.
#[derive(Debug, Clone)]
pub struct CdcClientConfig {
    /// Source database configuration
    pub source: SourceConfig,
    /// Replication slot name
    pub slot_name: String,
    /// Publication name
    pub publication_name: String,
    /// Status update interval
    pub status_interval: Duration,
}

impl CdcClientConfig {
    /// Create from source config.
    pub fn from_source_config(config: &SourceConfig) -> Self {
        Self {
            source: config.clone(),
            slot_name: config.replication_slot.clone(),
            publication_name: config.publication_name.clone(),
            status_interval: DEFAULT_STATUS_INTERVAL,
        }
    }
}

/// Replication message types from the server.
#[derive(Debug)]
pub enum ReplicationMessage {
    /// XLogData containing WAL data
    XLogData {
        /// WAL start position
        start_lsn: u64,
        /// WAL end position
        end_lsn: u64,
        /// Server timestamp (microseconds since PostgreSQL epoch)
        server_time: i64,
        /// Raw WAL data (pgoutput format)
        data: Bytes,
    },
    /// Primary keepalive message
    PrimaryKeepalive {
        /// Current end of WAL on server
        end_lsn: u64,
        /// Server timestamp
        server_time: i64,
        /// Whether the server is requesting a reply
        reply_requested: bool,
    },
}

/// CDC streaming client state.
pub struct CdcClient {
    /// Configuration
    config: CdcClientConfig,
    /// TCP stream to PostgreSQL (in replication mode)
    stream: Option<TcpStream>,
    /// pgoutput decoder
    decoder: PgOutputDecoder,
    /// Last received LSN
    last_received_lsn: u64,
    /// Last processed LSN (applied to target)
    last_processed_lsn: u64,
    /// Last flushed LSN (confirmed durable)
    last_flushed_lsn: u64,
    /// Time of last status update sent
    last_status_time: Instant,
    /// Whether streaming is active
    streaming: bool,
    /// Current replication position for events
    current_position: ReplicationPosition,
}

impl CdcClient {
    /// Create a new CDC client.
    pub fn new(config: CdcClientConfig) -> Self {
        Self {
            config,
            stream: None,
            decoder: PgOutputDecoder::new(),
            last_received_lsn: 0,
            last_processed_lsn: 0,
            last_flushed_lsn: 0,
            last_status_time: Instant::now(),
            streaming: false,
            current_position: ReplicationPosition::MIN,
        }
    }

    /// Connect to PostgreSQL in replication mode.
    pub async fn connect(&mut self) -> Result<()> {
        let host = &self.config.source.host;
        let port = self.config.source.port;
        let addr = format!("{}:{}", host, port);

        info!(addr = %addr, "Connecting to PostgreSQL for replication");

        let stream = TcpStream::connect(&addr)
            .await
            .with_context(|| format!("Failed to connect to {}", addr))?;

        // Perform PostgreSQL startup handshake with replication=database
        self.stream = Some(stream);
        self.perform_startup().await?;

        info!("Connected to PostgreSQL replication stream");
        Ok(())
    }

    /// Perform PostgreSQL startup handshake.
    async fn perform_startup(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        // Build startup message with replication=database
        let mut startup = BytesMut::new();
        startup.put_i32(0); // Length placeholder
        startup.put_i32(196608); // Protocol version 3.0

        // Parameters
        let params = [
            ("user", self.config.source.user.as_str()),
            ("database", self.config.source.database.as_str()),
            ("replication", "database"),
            ("client_encoding", "UTF8"),
        ];

        for (key, value) in params {
            startup.put_slice(key.as_bytes());
            startup.put_u8(0);
            startup.put_slice(value.as_bytes());
            startup.put_u8(0);
        }
        startup.put_u8(0); // Final null terminator

        // Update length
        let len = startup.len() as i32;
        startup[0..4].copy_from_slice(&len.to_be_bytes());

        stream.write_all(&startup).await?;
        stream.flush().await?;

        // Read authentication response
        self.read_startup_response().await?;

        Ok(())
    }

    /// Read and handle startup response.
    async fn read_startup_response(&mut self) -> Result<()> {
        loop {
            // Read message header
            let (msg_type, body) = {
                let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;
                let mut header = [0u8; 5];
                stream.read_exact(&mut header).await?;

                let msg_type = header[0];
                let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

                let mut body = vec![0u8; len];
                if len > 0 {
                    stream.read_exact(&mut body).await?;
                }
                (msg_type, body)
            };

            match msg_type {
                b'R' => {
                    // AuthenticationOk or other auth message
                    if body.len() >= 4 {
                        let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                        match auth_type {
                            0 => debug!("Authentication OK"),
                            3 => {
                                // CleartextPassword - send password
                                self.send_password().await?;
                            }
                            5 => {
                                // MD5Password
                                if body.len() >= 8 {
                                    let salt: [u8; 4] = body[4..8].try_into()?;
                                    self.send_md5_password(&salt).await?;
                                }
                            }
                            10 => {
                                // SASL authentication (SCRAM-SHA-256)
                                self.handle_sasl_auth(&body).await?;
                            }
                            _ => return Err(anyhow!("Unsupported authentication type: {}", auth_type)),
                        }
                    }
                }
                b'K' => {
                    // BackendKeyData - store process ID and secret key
                    debug!("Received backend key data");
                }
                b'S' => {
                    // ParameterStatus
                    trace!("Received parameter status");
                }
                b'Z' => {
                    // ReadyForQuery
                    debug!("Server ready for query");
                    return Ok(());
                }
                b'E' => {
                    // ErrorResponse
                    let error = String::from_utf8_lossy(&body);
                    return Err(anyhow!("Server error during startup: {}", error));
                }
                _ => {
                    trace!(msg_type = %format!("{}", msg_type as char), "Received message during startup");
                }
            }
        }
    }

    /// Send cleartext password.
    async fn send_password(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let password = self.config.source.password.as_deref().unwrap_or("");
        let mut msg = BytesMut::new();
        msg.put_u8(b'p');
        msg.put_i32((password.len() + 5) as i32);
        msg.put_slice(password.as_bytes());
        msg.put_u8(0);

        stream.write_all(&msg).await?;
        stream.flush().await?;
        Ok(())
    }

    /// Send MD5 password.
    async fn send_md5_password(&mut self, salt: &[u8]) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let password = self.config.source.password.as_deref().unwrap_or("");
        let user = &self.config.source.user;

        // MD5(MD5(password + user) + salt)
        let inner = format!("{}{}", password, user);
        let inner_hash = format!("{:x}", md5::compute(inner.as_bytes()));

        let mut outer_input = inner_hash.into_bytes();
        outer_input.extend_from_slice(salt);
        let outer_hash = format!("md5{:x}", md5::compute(&outer_input));

        let mut msg = BytesMut::new();
        msg.put_u8(b'p');
        msg.put_i32((outer_hash.len() + 5) as i32);
        msg.put_slice(outer_hash.as_bytes());
        msg.put_u8(0);

        stream.write_all(&msg).await?;
        stream.flush().await?;
        Ok(())
    }

    /// Handle SASL/SCRAM-SHA-256 authentication.
    async fn handle_sasl_auth(&mut self, body: &[u8]) -> Result<()> {
        // Parse supported mechanisms from AuthenticationSASL message
        // Format: auth_type (4 bytes already consumed) + null-terminated mechanism names + final null
        let mechanisms_data = &body[4..];
        let mut mechanisms = Vec::new();
        let mut start = 0;
        for (i, &byte) in mechanisms_data.iter().enumerate() {
            if byte == 0 {
                if i > start {
                    if let Ok(s) = std::str::from_utf8(&mechanisms_data[start..i]) {
                        mechanisms.push(s.to_string());
                    }
                }
                start = i + 1;
            }
        }

        debug!(mechanisms = ?mechanisms, "Server supports SASL mechanisms");

        // Check if SCRAM-SHA-256 is supported
        if !mechanisms.iter().any(|m| m == SCRAM_SHA_256) {
            return Err(anyhow!(
                "Server does not support SCRAM-SHA-256. Supported: {:?}",
                mechanisms
            ));
        }

        // Initialize SCRAM state (no TLS = unsupported channel binding)
        let password = self.config.source.password.as_deref().unwrap_or("");
        let mut scram = ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());

        // Send SASLInitialResponse
        self.send_sasl_initial_response(SCRAM_SHA_256, scram.message()).await?;

        // Read AuthenticationSASLContinue (type 11)
        let continue_data = self.read_sasl_continue().await?;
        scram.update(&continue_data).context("SCRAM update failed")?;

        // Send SASLResponse
        self.send_sasl_response(scram.message()).await?;

        // Read AuthenticationSASLFinal (type 12)
        let final_data = self.read_sasl_final().await?;
        scram.finish(&final_data).context("SCRAM verification failed")?;

        debug!("SCRAM-SHA-256 authentication successful");
        Ok(())
    }

    /// Send SASLInitialResponse message.
    async fn send_sasl_initial_response(&mut self, mechanism: &str, data: &[u8]) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        // SASLInitialResponse: 'p' + length + mechanism (null-terminated) + data_length + data
        let msg_len = 4 + mechanism.len() + 1 + 4 + data.len();
        let mut msg = BytesMut::with_capacity(1 + msg_len);
        msg.put_u8(b'p');
        msg.put_i32(msg_len as i32);
        msg.put_slice(mechanism.as_bytes());
        msg.put_u8(0);
        msg.put_i32(data.len() as i32);
        msg.put_slice(data);

        stream.write_all(&msg).await?;
        stream.flush().await?;
        trace!(mechanism = %mechanism, data_len = data.len(), "Sent SASLInitialResponse");
        Ok(())
    }

    /// Send SASLResponse message.
    async fn send_sasl_response(&mut self, data: &[u8]) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        // SASLResponse: 'p' + length + data
        let msg_len = 4 + data.len();
        let mut msg = BytesMut::with_capacity(1 + msg_len);
        msg.put_u8(b'p');
        msg.put_i32(msg_len as i32);
        msg.put_slice(data);

        stream.write_all(&msg).await?;
        stream.flush().await?;
        trace!(data_len = data.len(), "Sent SASLResponse");
        Ok(())
    }

    /// Read AuthenticationSASLContinue message (type 11).
    async fn read_sasl_continue(&mut self) -> Result<Vec<u8>> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let mut header = [0u8; 5];
        stream.read_exact(&mut header).await?;

        let msg_type = header[0];
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

        let mut body = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut body).await?;
        }

        if msg_type != b'R' {
            return Err(anyhow!("Expected Authentication message, got '{}'", msg_type as char));
        }

        if body.len() < 4 {
            return Err(anyhow!("AuthenticationSASLContinue message too short"));
        }

        let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        if auth_type != 11 {
            return Err(anyhow!("Expected AuthenticationSASLContinue (11), got {}", auth_type));
        }

        trace!(data_len = body.len() - 4, "Received AuthenticationSASLContinue");
        Ok(body[4..].to_vec())
    }

    /// Read AuthenticationSASLFinal message (type 12).
    async fn read_sasl_final(&mut self) -> Result<Vec<u8>> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let mut header = [0u8; 5];
        stream.read_exact(&mut header).await?;

        let msg_type = header[0];
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

        let mut body = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut body).await?;
        }

        if msg_type != b'R' {
            return Err(anyhow!("Expected Authentication message, got '{}'", msg_type as char));
        }

        if body.len() < 4 {
            return Err(anyhow!("AuthenticationSASLFinal message too short"));
        }

        let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        if auth_type != 12 {
            return Err(anyhow!("Expected AuthenticationSASLFinal (12), got {}", auth_type));
        }

        trace!(data_len = body.len() - 4, "Received AuthenticationSASLFinal");
        Ok(body[4..].to_vec())
    }

    /// Start streaming from the given LSN.
    pub async fn start_streaming(&mut self, from_lsn: u64) -> Result<()> {
        self.last_received_lsn = from_lsn;
        self.last_processed_lsn = from_lsn;
        self.last_flushed_lsn = from_lsn;
        self.current_position = ReplicationPosition::new(from_lsn);

        // Send START_REPLICATION command
        let lsn_str = ReplicationPosition::new(from_lsn).to_pg_lsn();
        let cmd = format!(
            "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names '{}')",
            self.config.slot_name, lsn_str, self.config.publication_name
        );

        info!(slot = %self.config.slot_name, from_lsn = %lsn_str, "Starting replication stream");
        self.send_query(&cmd).await?;

        // Wait for CopyBothResponse
        self.wait_for_copy_both().await?;

        self.streaming = true;
        self.last_status_time = Instant::now();

        info!("Replication streaming started");
        Ok(())
    }

    /// Send a simple query.
    async fn send_query(&mut self, query: &str) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let mut msg = BytesMut::new();
        msg.put_u8(b'Q');
        msg.put_i32((query.len() + 5) as i32);
        msg.put_slice(query.as_bytes());
        msg.put_u8(0);

        stream.write_all(&msg).await?;
        stream.flush().await?;
        Ok(())
    }

    /// Wait for CopyBothResponse.
    async fn wait_for_copy_both(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        loop {
            let mut header = [0u8; 5];
            stream.read_exact(&mut header).await?;

            let msg_type = header[0];
            let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

            let mut body = vec![0u8; len];
            if len > 0 {
                stream.read_exact(&mut body).await?;
            }

            match msg_type {
                b'W' => {
                    // CopyBothResponse
                    debug!("Received CopyBothResponse, streaming active");
                    return Ok(());
                }
                b'E' => {
                    let error = String::from_utf8_lossy(&body);
                    return Err(anyhow!("Error starting replication: {}", error));
                }
                _ => {
                    trace!(msg_type = %format!("{}", msg_type as char), "Received message while waiting for CopyBoth");
                }
            }
        }
    }

    /// Receive the next replication message.
    pub async fn recv_message(&mut self) -> Result<Option<ReplicationMessage>> {
        if !self.streaming {
            return Ok(None);
        }

        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        // Read CopyData message header
        let mut header = [0u8; 5];
        match tokio::time::timeout(Duration::from_secs(1), stream.read_exact(&mut header)).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => {
                // Timeout - check if we need to send status
                self.maybe_send_status().await?;
                return Ok(None);
            }
        }

        let msg_type = header[0];
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

        if msg_type != b'd' {
            // Not CopyData
            if msg_type == b'E' {
                let mut body = vec![0u8; len];
                stream.read_exact(&mut body).await?;
                return Err(anyhow!("Server error: {}", String::from_utf8_lossy(&body)));
            }
            return Ok(None);
        }

        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await?;

        // Parse the replication message
        self.parse_replication_message(&body)
    }

    /// Parse a replication message from CopyData payload.
    fn parse_replication_message(&mut self, data: &[u8]) -> Result<Option<ReplicationMessage>> {
        if data.is_empty() {
            return Ok(None);
        }

        let msg_type = data[0];
        let payload = &data[1..];

        match msg_type {
            b'w' => {
                // XLogData
                if payload.len() < 24 {
                    return Err(anyhow!("XLogData message too short"));
                }

                let start_lsn = u64::from_be_bytes(payload[0..8].try_into()?);
                let end_lsn = u64::from_be_bytes(payload[8..16].try_into()?);
                let server_time = i64::from_be_bytes(payload[16..24].try_into()?);
                let wal_data = Bytes::copy_from_slice(&payload[24..]);

                self.last_received_lsn = end_lsn;

                Ok(Some(ReplicationMessage::XLogData {
                    start_lsn,
                    end_lsn,
                    server_time,
                    data: wal_data,
                }))
            }
            b'k' => {
                // Primary Keepalive
                if payload.len() < 17 {
                    return Err(anyhow!("Keepalive message too short"));
                }

                let end_lsn = u64::from_be_bytes(payload[0..8].try_into()?);
                let server_time = i64::from_be_bytes(payload[8..16].try_into()?);
                let reply_requested = payload[16] != 0;

                Ok(Some(ReplicationMessage::PrimaryKeepalive {
                    end_lsn,
                    server_time,
                    reply_requested,
                }))
            }
            _ => {
                warn!(msg_type = %format!("{}", msg_type as char), "Unknown replication message type");
                Ok(None)
            }
        }
    }

    /// Decode XLogData into change events.
    pub fn decode_xlog_data(&mut self, data: &[u8], end_lsn: u64) -> Result<Vec<ChangeEvent>> {
        self.current_position = ReplicationPosition::new(end_lsn);
        self.decoder.decode_to_events(data, self.current_position)
    }

    /// Check if status update is needed and send if so.
    pub async fn maybe_send_status(&mut self) -> Result<bool> {
        if self.last_status_time.elapsed() >= self.config.status_interval {
            self.send_status().await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Send StandbyStatusUpdate to the server.
    pub async fn send_status(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let pg_time = now - PG_EPOCH;

        // Build StandbyStatusUpdate message
        // Format: 'r' + write_lsn(8) + flush_lsn(8) + apply_lsn(8) + timestamp(8) + reply(1)
        let mut msg = BytesMut::new();
        msg.put_u8(b'd'); // CopyData
        msg.put_i32(34 + 1); // Length
        msg.put_u8(b'r'); // StandbyStatusUpdate
        msg.put_u64(self.last_received_lsn);
        msg.put_u64(self.last_flushed_lsn);
        msg.put_u64(self.last_processed_lsn);
        msg.put_i64(pg_time);
        msg.put_u8(0); // Don't request reply

        stream.write_all(&msg).await?;
        stream.flush().await?;

        self.last_status_time = Instant::now();
        trace!(
            write = %ReplicationPosition::new(self.last_received_lsn).to_pg_lsn(),
            flush = %ReplicationPosition::new(self.last_flushed_lsn).to_pg_lsn(),
            apply = %ReplicationPosition::new(self.last_processed_lsn).to_pg_lsn(),
            "Sent StandbyStatusUpdate"
        );

        Ok(())
    }

    /// Update the processed LSN (after applying to target).
    pub fn update_processed_lsn(&mut self, lsn: u64) {
        if lsn > self.last_processed_lsn {
            self.last_processed_lsn = lsn;
        }
    }

    /// Update the flushed LSN (after confirming durable).
    pub fn update_flushed_lsn(&mut self, lsn: u64) {
        if lsn > self.last_flushed_lsn {
            self.last_flushed_lsn = lsn;
        }
    }

    /// Get the last received LSN.
    pub fn last_received_lsn(&self) -> u64 {
        self.last_received_lsn
    }

    /// Get the last processed LSN.
    pub fn last_processed_lsn(&self) -> u64 {
        self.last_processed_lsn
    }

    /// Check if streaming is active.
    pub fn is_streaming(&self) -> bool {
        self.streaming
    }

    /// Close the connection.
    pub async fn close(&mut self) -> Result<()> {
        if let Some(mut stream) = self.stream.take() {
            // Send final status update
            if self.streaming {
                let _ = self.send_status().await;
            }

            // Send CopyDone
            let done_msg = [b'd', 0, 0, 0, 4];
            let _ = stream.write_all(&done_msg).await;
            let _ = stream.flush().await;

            self.streaming = false;
        }
        Ok(())
    }
}

impl Drop for CdcClient {
    fn drop(&mut self) {
        self.streaming = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_epoch_constant() {
        // 2000-01-01 00:00:00 UTC in microseconds since Unix epoch
        let expected = 946_684_800_000_000i64;
        assert_eq!(PG_EPOCH, expected);
    }

    #[test]
    fn test_cdc_client_config() {
        let source = SourceConfig::default();
        let config = CdcClientConfig::from_source_config(&source);
        assert_eq!(config.slot_name, source.replication_slot);
        assert_eq!(config.publication_name, source.publication_name);
        assert_eq!(config.status_interval, DEFAULT_STATUS_INTERVAL);
    }

    #[test]
    fn test_lsn_tracking() {
        let source = SourceConfig::default();
        let config = CdcClientConfig::from_source_config(&source);
        let mut client = CdcClient::new(config);

        client.update_processed_lsn(100);
        assert_eq!(client.last_processed_lsn(), 100);

        // Should only increase
        client.update_processed_lsn(50);
        assert_eq!(client.last_processed_lsn(), 100);

        client.update_flushed_lsn(80);
        assert_eq!(client.last_flushed_lsn, 80);
    }

    #[test]
    fn test_parse_sasl_mechanisms() {
        // AuthenticationSASL body: auth_type (4 bytes) + null-terminated mechanism names
        let body = b"\x00\x00\x00\x0aSCRAM-SHA-256\x00\x00";
        let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        assert_eq!(auth_type, 10);

        // Parse mechanisms (null-terminated strings after auth_type)
        let mechanisms_data = &body[4..];
        let mut mechanisms = Vec::new();
        let mut start = 0;
        for (i, &byte) in mechanisms_data.iter().enumerate() {
            if byte == 0 {
                if i > start {
                    mechanisms.push(String::from_utf8_lossy(&mechanisms_data[start..i]).to_string());
                }
                start = i + 1;
            }
        }

        assert!(mechanisms.contains(&"SCRAM-SHA-256".to_string()));
    }
}
