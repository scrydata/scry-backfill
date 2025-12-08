//! PostgreSQL pgoutput logical decoding plugin message decoder.
//!
//! pgoutput is PostgreSQL's built-in logical decoding output plugin (since PG10).
//! It sends binary messages describing database changes over the replication protocol.
//!
//! Message types:
//! - Begin ('B'): Transaction start
//! - Commit ('C'): Transaction end
//! - Origin ('O'): Replication origin
//! - Relation ('R'): Table schema definition
//! - Type ('Y'): Custom type definition
//! - Insert ('I'): Row insertion
//! - Update ('U'): Row update
//! - Delete ('D'): Row deletion
//! - Truncate ('T'): Table truncation

use anyhow::{anyhow, Context, Result};
use bytes::{Buf, Bytes};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{debug, trace, warn};

use scry_backfill_core::protocol::{
    ChangeEvent, ChangeOperation, ReplicationPosition, Row, TableRef, Value,
};
use scry_protocol::database_event::{
    ColumnMeta, ColumnValue, DatabaseEvent, DatabaseEventBuilder, OperationType,
    RelationMeta, ReplicaIdentity as DbReplicaIdentity, Row as DbRow,
};

use crate::types::{decode_pg_binary, oid, parse_pg_text};

/// pgoutput message types
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MessageType {
    Begin = b'B',
    Commit = b'C',
    Origin = b'O',
    Relation = b'R',
    Type = b'Y',
    Insert = b'I',
    Update = b'U',
    Delete = b'D',
    Truncate = b'T',
    Message = b'M',         // Logical decoding message
    StreamStart = b'S',     // Streaming transaction start (PG14+)
    StreamStop = b'E',      // Streaming transaction stop (PG14+)
    StreamCommit = b'c',    // Streaming transaction commit (PG14+)
    StreamAbort = b'A',     // Streaming transaction abort (PG14+)
}

impl TryFrom<u8> for MessageType {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            b'B' => Ok(Self::Begin),
            b'C' => Ok(Self::Commit),
            b'O' => Ok(Self::Origin),
            b'R' => Ok(Self::Relation),
            b'Y' => Ok(Self::Type),
            b'I' => Ok(Self::Insert),
            b'U' => Ok(Self::Update),
            b'D' => Ok(Self::Delete),
            b'T' => Ok(Self::Truncate),
            b'M' => Ok(Self::Message),
            b'S' => Ok(Self::StreamStart),
            b'E' => Ok(Self::StreamStop),
            b'c' => Ok(Self::StreamCommit),
            b'A' => Ok(Self::StreamAbort),
            _ => Err(anyhow!("Unknown pgoutput message type: 0x{:02X} ('{}')", value, value as char)),
        }
    }
}

/// Decoded pgoutput message
#[derive(Debug, Clone)]
pub enum PgOutputMessage {
    /// Transaction begin
    Begin {
        /// Final LSN of the transaction
        final_lsn: u64,
        /// Transaction commit timestamp (microseconds since PostgreSQL epoch)
        timestamp: i64,
        /// Transaction ID (XID)
        xid: u32,
    },

    /// Transaction commit
    Commit {
        /// Commit flags (currently unused, always 0)
        flags: u8,
        /// LSN of the commit record
        commit_lsn: u64,
        /// End LSN of the transaction
        end_lsn: u64,
        /// Transaction commit timestamp (microseconds since PostgreSQL epoch)
        timestamp: i64,
    },

    /// Replication origin
    Origin {
        /// Origin LSN
        origin_lsn: u64,
        /// Origin name
        origin_name: String,
    },

    /// Relation (table) definition
    Relation {
        /// Relation OID
        rel_id: u32,
        /// Schema name
        schema: String,
        /// Table name
        name: String,
        /// Replica identity setting
        replica_identity: ReplicaIdentity,
        /// Column definitions
        columns: Vec<RelationColumn>,
    },

    /// Type definition (for custom types)
    Type {
        /// Type OID
        type_id: u32,
        /// Schema name
        schema: String,
        /// Type name
        name: String,
    },

    /// Row insertion
    Insert {
        /// Relation OID
        rel_id: u32,
        /// New tuple data
        new_tuple: TupleData,
    },

    /// Row update
    Update {
        /// Relation OID
        rel_id: u32,
        /// Old tuple data (only if replica identity is FULL or contains key columns)
        old_tuple: Option<TupleData>,
        /// New tuple data
        new_tuple: TupleData,
    },

    /// Row deletion
    Delete {
        /// Relation OID
        rel_id: u32,
        /// Old tuple data (key columns or full row depending on replica identity)
        old_tuple: TupleData,
    },

    /// Table truncation
    Truncate {
        /// Number of relations
        num_relations: i32,
        /// Truncate options (CASCADE, RESTART IDENTITY)
        options: u8,
        /// Relation OIDs
        rel_ids: Vec<u32>,
    },

    /// Logical decoding message
    Message {
        /// Transaction flag
        transactional: bool,
        /// LSN
        lsn: u64,
        /// Prefix
        prefix: String,
        /// Content
        content: Vec<u8>,
    },

    /// Streaming transaction start (PG14+)
    StreamStart {
        /// Transaction ID
        xid: u32,
        /// First segment flag
        first_segment: bool,
    },

    /// Streaming transaction stop (PG14+)
    StreamStop,

    /// Streaming transaction commit (PG14+)
    StreamCommit {
        /// Transaction ID
        xid: u32,
        /// Commit flags
        flags: u8,
        /// Commit LSN
        commit_lsn: u64,
        /// End LSN
        end_lsn: u64,
        /// Commit timestamp
        timestamp: i64,
    },

    /// Streaming transaction abort (PG14+)
    StreamAbort {
        /// Transaction ID
        xid: u32,
        /// Subxact ID
        subxid: u32,
    },
}

/// Replica identity setting for a relation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaIdentity {
    /// Default (primary key or unique index)
    Default,
    /// Nothing (no old row data for UPDATE/DELETE)
    Nothing,
    /// Full (complete old row for UPDATE/DELETE)
    Full,
    /// Index (specific index columns)
    Index,
}

impl From<u8> for ReplicaIdentity {
    fn from(value: u8) -> Self {
        match value {
            b'd' => Self::Default,
            b'n' => Self::Nothing,
            b'f' => Self::Full,
            b'i' => Self::Index,
            _ => {
                warn!(value, "Unknown replica identity, defaulting to Default");
                Self::Default
            }
        }
    }
}

/// Column definition in a relation message
#[derive(Debug, Clone)]
pub struct RelationColumn {
    /// Column flags (1 = part of key)
    pub flags: u8,
    /// Column name
    pub name: String,
    /// Type OID
    pub type_oid: u32,
    /// Type modifier (e.g., varchar length)
    pub type_modifier: i32,
}

impl RelationColumn {
    /// Check if this column is part of the replica identity key
    pub fn is_key(&self) -> bool {
        self.flags & 1 != 0
    }
}

/// Tuple data from Insert/Update/Delete messages
#[derive(Debug, Clone)]
pub struct TupleData {
    /// Column values
    pub columns: Vec<TupleColumn>,
}

/// Individual column value in a tuple
#[derive(Debug, Clone)]
pub enum TupleColumn {
    /// NULL value
    Null,
    /// Unchanged TOAST value (for updates)
    Unchanged,
    /// Text format value
    Text(String),
    /// Binary format value
    Binary(Vec<u8>),
}

/// Relation information cached by the decoder
#[derive(Debug, Clone)]
pub struct RelationInfo {
    /// Relation OID
    pub rel_id: u32,
    /// Schema name
    pub schema: String,
    /// Table name
    pub name: String,
    /// Replica identity setting
    pub replica_identity: ReplicaIdentity,
    /// Column definitions
    pub columns: Vec<RelationColumn>,
}

impl From<&PgOutputMessage> for Option<RelationInfo> {
    fn from(msg: &PgOutputMessage) -> Self {
        match msg {
            PgOutputMessage::Relation {
                rel_id,
                schema,
                name,
                replica_identity,
                columns,
            } => Some(RelationInfo {
                rel_id: *rel_id,
                schema: schema.clone(),
                name: name.clone(),
                replica_identity: *replica_identity,
                columns: columns.clone(),
            }),
            _ => None,
        }
    }
}

/// pgoutput message decoder with relation caching
pub struct PgOutputDecoder {
    /// Cached relation information by OID
    relations: HashMap<u32, RelationInfo>,
    /// Current transaction ID (if in transaction)
    current_xid: Option<u32>,
    /// Current transaction timestamp
    current_timestamp: Option<SystemTime>,
}

impl PgOutputDecoder {
    /// Create a new decoder
    pub fn new() -> Self {
        Self {
            relations: HashMap::new(),
            current_xid: None,
            current_timestamp: None,
        }
    }

    /// Decode a pgoutput message from raw bytes
    pub fn decode_message(&mut self, data: &[u8]) -> Result<PgOutputMessage> {
        if data.is_empty() {
            return Err(anyhow!("Empty pgoutput message"));
        }

        let msg_type = MessageType::try_from(data[0])?;
        let mut buf = Bytes::copy_from_slice(&data[1..]);

        match msg_type {
            MessageType::Begin => self.decode_begin(&mut buf),
            MessageType::Commit => self.decode_commit(&mut buf),
            MessageType::Origin => self.decode_origin(&mut buf),
            MessageType::Relation => self.decode_relation(&mut buf),
            MessageType::Type => self.decode_type(&mut buf),
            MessageType::Insert => self.decode_insert(&mut buf),
            MessageType::Update => self.decode_update(&mut buf),
            MessageType::Delete => self.decode_delete(&mut buf),
            MessageType::Truncate => self.decode_truncate(&mut buf),
            MessageType::Message => self.decode_message_msg(&mut buf),
            MessageType::StreamStart => self.decode_stream_start(&mut buf),
            MessageType::StreamStop => Ok(PgOutputMessage::StreamStop),
            MessageType::StreamCommit => self.decode_stream_commit(&mut buf),
            MessageType::StreamAbort => self.decode_stream_abort(&mut buf),
        }
    }

    /// Decode a pgoutput message and convert to ChangeEvent(s)
    pub fn decode_to_events(&mut self, data: &[u8], position: ReplicationPosition) -> Result<Vec<ChangeEvent>> {
        let msg = self.decode_message(data)?;
        self.message_to_events(msg, position)
    }

    /// Convert a decoded message to ChangeEvent(s)
    pub fn message_to_events(&mut self, msg: PgOutputMessage, position: ReplicationPosition) -> Result<Vec<ChangeEvent>> {
        match msg {
            PgOutputMessage::Begin { xid, timestamp, final_lsn } => {
                self.current_xid = Some(xid);
                self.current_timestamp = Some(pg_timestamp_to_system_time(timestamp));

                Ok(vec![ChangeEvent {
                    table: TableRef::public(""), // No specific table for Begin
                    operation: ChangeOperation::Begin,
                    position: ReplicationPosition::new(final_lsn),
                    transaction_id: Some(xid as u64),
                    timestamp: self.current_timestamp,
                    new_row: None,
                    old_row: None,
                    columns: vec![],
                }])
            }

            PgOutputMessage::Commit { end_lsn, timestamp, .. } => {
                let xid = self.current_xid.take();
                let ts = Some(pg_timestamp_to_system_time(timestamp));
                self.current_timestamp = None;

                Ok(vec![ChangeEvent {
                    table: TableRef::public(""), // No specific table for Commit
                    operation: ChangeOperation::Commit,
                    position: ReplicationPosition::new(end_lsn),
                    transaction_id: xid.map(|x| x as u64),
                    timestamp: ts,
                    new_row: None,
                    old_row: None,
                    columns: vec![],
                }])
            }

            PgOutputMessage::Relation {
                rel_id,
                schema,
                name,
                replica_identity,
                columns,
            } => {
                // Cache the relation info
                self.relations.insert(
                    rel_id,
                    RelationInfo {
                        rel_id,
                        schema,
                        name,
                        replica_identity,
                        columns,
                    },
                );
                // Relation messages don't produce ChangeEvents
                Ok(vec![])
            }

            PgOutputMessage::Insert { rel_id, new_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let new_row = self.tuple_to_row(&new_tuple, &rel.columns)?;
                let columns = rel.columns.iter().map(|c| c.name.clone()).collect();

                Ok(vec![ChangeEvent {
                    table: TableRef::new(&rel.schema, &rel.name),
                    operation: ChangeOperation::Insert,
                    position,
                    transaction_id: self.current_xid.map(|x| x as u64),
                    timestamp: self.current_timestamp,
                    new_row: Some(new_row),
                    old_row: None,
                    columns,
                }])
            }

            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let new_row = self.tuple_to_row(&new_tuple, &rel.columns)?;
                let old_row = if let Some(old) = old_tuple {
                    Some(self.tuple_to_row(&old, &rel.columns)?)
                } else {
                    None
                };
                let columns = rel.columns.iter().map(|c| c.name.clone()).collect();

                Ok(vec![ChangeEvent {
                    table: TableRef::new(&rel.schema, &rel.name),
                    operation: ChangeOperation::Update,
                    position,
                    transaction_id: self.current_xid.map(|x| x as u64),
                    timestamp: self.current_timestamp,
                    new_row: Some(new_row),
                    old_row,
                    columns,
                }])
            }

            PgOutputMessage::Delete { rel_id, old_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let old_row = self.tuple_to_row(&old_tuple, &rel.columns)?;
                let columns = rel.columns.iter().map(|c| c.name.clone()).collect();

                Ok(vec![ChangeEvent {
                    table: TableRef::new(&rel.schema, &rel.name),
                    operation: ChangeOperation::Delete,
                    position,
                    transaction_id: self.current_xid.map(|x| x as u64),
                    timestamp: self.current_timestamp,
                    new_row: None,
                    old_row: Some(old_row),
                    columns,
                }])
            }

            // Other message types don't produce ChangeEvents
            _ => Ok(vec![]),
        }
    }

    /// Get cached relation info
    fn get_relation(&self, rel_id: u32) -> Result<&RelationInfo> {
        self.relations
            .get(&rel_id)
            .ok_or_else(|| anyhow!("Unknown relation OID: {}. Missing Relation message?", rel_id))
    }

    /// Convert tuple data to a Row
    fn tuple_to_row(&self, tuple: &TupleData, columns: &[RelationColumn]) -> Result<Row> {
        if tuple.columns.len() != columns.len() {
            // This can happen with REPLICA IDENTITY FULL when some columns are unchanged
            // We'll handle mismatches by using NULL for missing columns
            warn!(
                tuple_cols = tuple.columns.len(),
                rel_cols = columns.len(),
                "Tuple column count mismatch"
            );
        }

        let mut values = Vec::with_capacity(columns.len());

        for (i, col) in columns.iter().enumerate() {
            let value = if i < tuple.columns.len() {
                match &tuple.columns[i] {
                    TupleColumn::Null => Value::Null,
                    TupleColumn::Unchanged => {
                        // For unchanged TOAST columns, we don't have the data
                        // This should only happen in UPDATE with unchanged large values
                        Value::Null // Caller should handle this specially
                    }
                    TupleColumn::Text(s) => parse_pg_text(s, col.type_oid)?,
                    TupleColumn::Binary(data) => decode_pg_binary(data, col.type_oid)?,
                }
            } else {
                Value::Null
            };
            values.push(value);
        }

        Ok(Row::new(values))
    }

    /// Decode a pgoutput message and convert to DatabaseEvent(s).
    ///
    /// This method preserves binary column data for zero-copy efficiency.
    pub fn decode_to_database_events(
        &mut self,
        data: &[u8],
        position: u64,
    ) -> Result<Vec<DatabaseEvent>> {
        let msg = self.decode_message(data)?;
        self.message_to_database_events(msg, position)
    }

    /// Convert a decoded message to DatabaseEvent(s) with preserved binary data.
    pub fn message_to_database_events(
        &mut self,
        msg: PgOutputMessage,
        position: u64,
    ) -> Result<Vec<DatabaseEvent>> {
        match msg {
            PgOutputMessage::Begin { xid, timestamp, final_lsn } => {
                self.current_xid = Some(xid);
                self.current_timestamp = Some(pg_timestamp_to_system_time(timestamp));

                let event = DatabaseEventBuilder::new(OperationType::Begin, "", "")
                    .position(final_lsn)
                    .transaction_id(xid as u64)
                    .timestamp_us(pg_timestamp_to_micros(timestamp))
                    .build();

                Ok(vec![event])
            }

            PgOutputMessage::Commit { end_lsn, timestamp, .. } => {
                let xid = self.current_xid.take();
                self.current_timestamp = None;

                let event = DatabaseEventBuilder::new(OperationType::Commit, "", "")
                    .position(end_lsn)
                    .transaction_id(xid.map(|x| x as u64).unwrap_or(0))
                    .timestamp_us(pg_timestamp_to_micros(timestamp))
                    .build();

                Ok(vec![event])
            }

            PgOutputMessage::Relation {
                rel_id,
                schema,
                name,
                replica_identity,
                columns,
            } => {
                // Cache the relation info for later use in DML events
                self.relations.insert(
                    rel_id,
                    RelationInfo {
                        rel_id,
                        schema,
                        name,
                        replica_identity,
                        columns,
                    },
                );

                // Relation messages don't produce DatabaseEvents - they're metadata only
                // The relation info is cached and used when decoding Insert/Update/Delete
                Ok(vec![])
            }

            PgOutputMessage::Insert { rel_id, new_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let new_row = self.tuple_to_db_row(&new_tuple, &rel.columns)?;
                let columns: Vec<String> = rel.columns.iter().map(|c| c.name.clone()).collect();

                let event = DatabaseEventBuilder::new(
                    OperationType::Insert,
                    &rel.schema,
                    &rel.name,
                )
                .position(position)
                .transaction_id(self.current_xid.map(|x| x as u64).unwrap_or(0))
                .timestamp_us(self.current_timestamp_us())
                .columns(columns)
                .new_row(new_row)
                .build();

                Ok(vec![event])
            }

            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let new_row = self.tuple_to_db_row(&new_tuple, &rel.columns)?;
                let old_row = if let Some(old) = old_tuple {
                    Some(self.tuple_to_db_row(&old, &rel.columns)?)
                } else {
                    None
                };
                let columns: Vec<String> = rel.columns.iter().map(|c| c.name.clone()).collect();

                let mut builder = DatabaseEventBuilder::new(
                    OperationType::Update,
                    &rel.schema,
                    &rel.name,
                )
                .position(position)
                .transaction_id(self.current_xid.map(|x| x as u64).unwrap_or(0))
                .timestamp_us(self.current_timestamp_us())
                .columns(columns)
                .new_row(new_row);

                if let Some(old) = old_row {
                    builder = builder.old_row(old);
                }

                Ok(vec![builder.build()])
            }

            PgOutputMessage::Delete { rel_id, old_tuple } => {
                let rel = self.get_relation(rel_id)?;
                let old_row = self.tuple_to_db_row(&old_tuple, &rel.columns)?;
                let columns: Vec<String> = rel.columns.iter().map(|c| c.name.clone()).collect();

                let event = DatabaseEventBuilder::new(
                    OperationType::Delete,
                    &rel.schema,
                    &rel.name,
                )
                .position(position)
                .transaction_id(self.current_xid.map(|x| x as u64).unwrap_or(0))
                .timestamp_us(self.current_timestamp_us())
                .columns(columns)
                .old_row(old_row)
                .build();

                Ok(vec![event])
            }

            PgOutputMessage::Truncate { rel_ids, .. } => {
                let mut events = Vec::new();
                for rel_id in rel_ids {
                    if let Ok(rel) = self.get_relation(rel_id) {
                        let event = DatabaseEventBuilder::new(
                            OperationType::Truncate,
                            &rel.schema,
                            &rel.name,
                        )
                        .position(position)
                        .transaction_id(self.current_xid.map(|x| x as u64).unwrap_or(0))
                        .timestamp_us(self.current_timestamp_us())
                        .build();
                        events.push(event);
                    }
                }
                Ok(events)
            }

            // Other message types don't produce DatabaseEvents
            _ => Ok(vec![]),
        }
    }

    /// Convert tuple data to a DbRow with preserved binary data.
    fn tuple_to_db_row(&self, tuple: &TupleData, columns: &[RelationColumn]) -> Result<DbRow> {
        let mut values = Vec::with_capacity(columns.len());

        for (i, col) in columns.iter().enumerate() {
            let cv = if i < tuple.columns.len() {
                match &tuple.columns[i] {
                    TupleColumn::Null => ColumnValue::null(),
                    TupleColumn::Unchanged => {
                        // Mark as unchanged - consumer should handle this
                        ColumnValue::null() // TODO: Add Unchanged marker to ColumnValue
                    }
                    TupleColumn::Text(s) => {
                        // For text format, parse to Value then encode to binary
                        let value = parse_pg_text(s, col.type_oid)?;
                        self.value_to_column_value(&value, col.type_oid)
                    }
                    TupleColumn::Binary(data) => {
                        // Preserve raw binary data - this is the zero-copy path!
                        let type_tag = oid::to_type_tag(col.type_oid);
                        ColumnValue::from_pg_binary(type_tag, col.type_oid, data.clone())
                    }
                }
            } else {
                ColumnValue::null()
            };
            values.push(cv);
        }

        Ok(DbRow::new(values))
    }

    /// Convert a Value to ColumnValue by encoding to PostgreSQL binary format.
    fn value_to_column_value(&self, value: &Value, type_oid: u32) -> ColumnValue {
        use crate::types::encode_pg_binary;

        let type_tag = oid::to_type_tag(type_oid);
        match encode_pg_binary(value, type_oid) {
            Ok(Some(bytes)) => ColumnValue::from_pg_binary(type_tag, type_oid, bytes),
            Ok(None) => ColumnValue::null(), // NULL value
            Err(_) => ColumnValue::null(),
        }
    }

    /// Build RelationMeta from cached relation info.
    fn build_relation_meta(&self, rel_id: u32) -> Result<RelationMeta> {
        let rel = self.get_relation(rel_id)?;

        let columns: Vec<ColumnMeta> = rel
            .columns
            .iter()
            .map(|c| ColumnMeta {
                name: c.name.clone(),
                type_oid: c.type_oid,
                type_modifier: c.type_modifier,
                is_key: c.is_key(),
            })
            .collect();

        let replica_identity = match rel.replica_identity {
            ReplicaIdentity::Default => DbReplicaIdentity::Default,
            ReplicaIdentity::Nothing => DbReplicaIdentity::Nothing,
            ReplicaIdentity::Full => DbReplicaIdentity::Full,
            ReplicaIdentity::Index => DbReplicaIdentity::Index,
        };

        Ok(RelationMeta {
            rel_id,
            schema: rel.schema.clone(),
            table: rel.name.clone(),
            columns,
            replica_identity,
        })
    }

    /// Get current timestamp as microseconds since Unix epoch.
    fn current_timestamp_us(&self) -> u64 {
        self.current_timestamp
            .map(|t| {
                t.duration_since(UNIX_EPOCH)
                    .map(|d| d.as_micros() as u64)
                    .unwrap_or(0)
            })
            .unwrap_or(0)
    }

    // Decode individual message types

    fn decode_begin(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 8 + 8 + 4, "Begin")?;
        let final_lsn = buf.get_u64();
        let timestamp = buf.get_i64();
        let xid = buf.get_u32();

        trace!(xid, final_lsn, "Decoded Begin message");

        Ok(PgOutputMessage::Begin {
            final_lsn,
            timestamp,
            xid,
        })
    }

    fn decode_commit(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 1 + 8 + 8 + 8, "Commit")?;
        let flags = buf.get_u8();
        let commit_lsn = buf.get_u64();
        let end_lsn = buf.get_u64();
        let timestamp = buf.get_i64();

        trace!(commit_lsn, end_lsn, "Decoded Commit message");

        Ok(PgOutputMessage::Commit {
            flags,
            commit_lsn,
            end_lsn,
            timestamp,
        })
    }

    fn decode_origin(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 8, "Origin")?;
        let origin_lsn = buf.get_u64();
        let origin_name = read_cstring(buf)?;

        debug!(origin_lsn, %origin_name, "Decoded Origin message");

        Ok(PgOutputMessage::Origin {
            origin_lsn,
            origin_name,
        })
    }

    fn decode_relation(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Relation")?;
        let rel_id = buf.get_u32();
        let schema = read_cstring(buf)?;
        let name = read_cstring(buf)?;

        ensure_remaining(buf, 1 + 2, "Relation columns")?;
        let replica_identity = ReplicaIdentity::from(buf.get_u8());
        let num_columns = buf.get_i16() as usize;

        let mut columns = Vec::with_capacity(num_columns);
        for _ in 0..num_columns {
            ensure_remaining(buf, 1, "Relation column flags")?;
            let flags = buf.get_u8();
            let col_name = read_cstring(buf)?;

            ensure_remaining(buf, 4 + 4, "Relation column type")?;
            let type_oid = buf.get_u32();
            let type_modifier = buf.get_i32();

            columns.push(RelationColumn {
                flags,
                name: col_name,
                type_oid,
                type_modifier,
            });
        }

        debug!(rel_id, %schema, %name, num_columns, "Decoded Relation message");

        Ok(PgOutputMessage::Relation {
            rel_id,
            schema,
            name,
            replica_identity,
            columns,
        })
    }

    fn decode_type(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Type")?;
        let type_id = buf.get_u32();
        let schema = read_cstring(buf)?;
        let name = read_cstring(buf)?;

        debug!(type_id, %schema, %name, "Decoded Type message");

        Ok(PgOutputMessage::Type {
            type_id,
            schema,
            name,
        })
    }

    fn decode_insert(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Insert")?;
        let rel_id = buf.get_u32();

        ensure_remaining(buf, 1, "Insert tuple marker")?;
        let tuple_marker = buf.get_u8();
        if tuple_marker != b'N' {
            return Err(anyhow!(
                "Expected 'N' tuple marker for Insert, got '{}'",
                tuple_marker as char
            ));
        }

        let new_tuple = self.decode_tuple(buf)?;

        trace!(rel_id, "Decoded Insert message");

        Ok(PgOutputMessage::Insert { rel_id, new_tuple })
    }

    fn decode_update(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Update")?;
        let rel_id = buf.get_u32();

        ensure_remaining(buf, 1, "Update tuple marker")?;
        let marker = buf.get_u8();

        let (old_tuple, new_marker) = match marker {
            b'K' | b'O' => {
                // K = key columns only, O = old tuple (full row)
                let old = self.decode_tuple(buf)?;
                ensure_remaining(buf, 1, "Update new tuple marker")?;
                let new_marker = buf.get_u8();
                (Some(old), new_marker)
            }
            _ => (None, marker),
        };

        if new_marker != b'N' {
            return Err(anyhow!(
                "Expected 'N' marker for new tuple in Update, got '{}'",
                new_marker as char
            ));
        }

        let new_tuple = self.decode_tuple(buf)?;

        trace!(rel_id, has_old = old_tuple.is_some(), "Decoded Update message");

        Ok(PgOutputMessage::Update {
            rel_id,
            old_tuple,
            new_tuple,
        })
    }

    fn decode_delete(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Delete")?;
        let rel_id = buf.get_u32();

        ensure_remaining(buf, 1, "Delete tuple marker")?;
        let marker = buf.get_u8();

        if marker != b'K' && marker != b'O' {
            return Err(anyhow!(
                "Expected 'K' or 'O' marker for Delete, got '{}'",
                marker as char
            ));
        }

        let old_tuple = self.decode_tuple(buf)?;

        trace!(rel_id, "Decoded Delete message");

        Ok(PgOutputMessage::Delete { rel_id, old_tuple })
    }

    fn decode_truncate(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4, "Truncate")?;
        let num_relations = buf.get_i32();

        ensure_remaining(buf, 1, "Truncate options")?;
        let options = buf.get_u8();

        let mut rel_ids = Vec::with_capacity(num_relations as usize);
        for _ in 0..num_relations {
            ensure_remaining(buf, 4, "Truncate rel_id")?;
            rel_ids.push(buf.get_u32());
        }

        debug!(num_relations, options, "Decoded Truncate message");

        Ok(PgOutputMessage::Truncate {
            num_relations,
            options,
            rel_ids,
        })
    }

    fn decode_message_msg(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 1, "Message transactional")?;
        let transactional = buf.get_u8() != 0;

        ensure_remaining(buf, 8, "Message LSN")?;
        let lsn = buf.get_u64();

        let prefix = read_cstring(buf)?;

        ensure_remaining(buf, 4, "Message content length")?;
        let content_len = buf.get_u32() as usize;

        ensure_remaining(buf, content_len, "Message content")?;
        let content = buf.copy_to_bytes(content_len).to_vec();

        debug!(lsn, %prefix, content_len, "Decoded Message");

        Ok(PgOutputMessage::Message {
            transactional,
            lsn,
            prefix,
            content,
        })
    }

    fn decode_stream_start(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4 + 1, "StreamStart")?;
        let xid = buf.get_u32();
        let first_segment = buf.get_u8() != 0;

        debug!(xid, first_segment, "Decoded StreamStart message");

        Ok(PgOutputMessage::StreamStart { xid, first_segment })
    }

    fn decode_stream_commit(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4 + 1 + 8 + 8 + 8, "StreamCommit")?;
        let xid = buf.get_u32();
        let flags = buf.get_u8();
        let commit_lsn = buf.get_u64();
        let end_lsn = buf.get_u64();
        let timestamp = buf.get_i64();

        debug!(xid, commit_lsn, end_lsn, "Decoded StreamCommit message");

        Ok(PgOutputMessage::StreamCommit {
            xid,
            flags,
            commit_lsn,
            end_lsn,
            timestamp,
        })
    }

    fn decode_stream_abort(&mut self, buf: &mut Bytes) -> Result<PgOutputMessage> {
        ensure_remaining(buf, 4 + 4, "StreamAbort")?;
        let xid = buf.get_u32();
        let subxid = buf.get_u32();

        debug!(xid, subxid, "Decoded StreamAbort message");

        Ok(PgOutputMessage::StreamAbort { xid, subxid })
    }

    /// Decode a tuple (row data)
    fn decode_tuple(&self, buf: &mut Bytes) -> Result<TupleData> {
        ensure_remaining(buf, 2, "Tuple column count")?;
        let num_columns = buf.get_i16() as usize;

        let mut columns = Vec::with_capacity(num_columns);

        for _ in 0..num_columns {
            ensure_remaining(buf, 1, "Tuple column type")?;
            let col_type = buf.get_u8();

            let column = match col_type {
                b'n' => TupleColumn::Null,
                b'u' => TupleColumn::Unchanged,
                b't' => {
                    // Text format
                    ensure_remaining(buf, 4, "Tuple text length")?;
                    let len = buf.get_i32() as usize;
                    ensure_remaining(buf, len, "Tuple text data")?;
                    let data = buf.copy_to_bytes(len);
                    let text = String::from_utf8(data.to_vec())
                        .context("Invalid UTF-8 in tuple text column")?;
                    TupleColumn::Text(text)
                }
                b'b' => {
                    // Binary format
                    ensure_remaining(buf, 4, "Tuple binary length")?;
                    let len = buf.get_i32() as usize;
                    ensure_remaining(buf, len, "Tuple binary data")?;
                    let data = buf.copy_to_bytes(len).to_vec();
                    TupleColumn::Binary(data)
                }
                _ => {
                    return Err(anyhow!(
                        "Unknown tuple column type: 0x{:02X} ('{}')",
                        col_type,
                        col_type as char
                    ));
                }
            };

            columns.push(column);
        }

        Ok(TupleData { columns })
    }

    /// Get the current transaction ID if in a transaction
    pub fn current_transaction_id(&self) -> Option<u32> {
        self.current_xid
    }

    /// Clear cached relations (e.g., on reconnection)
    pub fn clear_cache(&mut self) {
        self.relations.clear();
        self.current_xid = None;
        self.current_timestamp = None;
    }
}

impl Default for PgOutputDecoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Ensure the buffer has at least `needed` bytes remaining
fn ensure_remaining(buf: &Bytes, needed: usize, context: &str) -> Result<()> {
    if buf.remaining() < needed {
        Err(anyhow!(
            "{}: need {} bytes but only {} remaining",
            context,
            needed,
            buf.remaining()
        ))
    } else {
        Ok(())
    }
}

/// Read a null-terminated C string from the buffer
fn read_cstring(buf: &mut Bytes) -> Result<String> {
    let mut bytes = Vec::new();
    loop {
        if !buf.has_remaining() {
            return Err(anyhow!("Unexpected end of buffer while reading C string"));
        }
        let b = buf.get_u8();
        if b == 0 {
            break;
        }
        bytes.push(b);
    }
    String::from_utf8(bytes).context("Invalid UTF-8 in C string")
}

/// Convert PostgreSQL timestamp (microseconds since 2000-01-01) to SystemTime
pub fn pg_timestamp_to_system_time(pg_micros: i64) -> SystemTime {
    // PostgreSQL epoch is 2000-01-01 00:00:00 UTC
    // Unix epoch is 1970-01-01 00:00:00 UTC
    // Difference: 946684800 seconds = 946684800000000 microseconds
    const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

    let unix_micros = pg_micros.saturating_add(PG_EPOCH_OFFSET_MICROS);

    if unix_micros >= 0 {
        UNIX_EPOCH + Duration::from_micros(unix_micros as u64)
    } else {
        // Handle dates before Unix epoch (unlikely in practice)
        UNIX_EPOCH - Duration::from_micros((-unix_micros) as u64)
    }
}

/// Convert PostgreSQL timestamp to Unix microseconds
pub fn pg_timestamp_to_micros(pg_micros: i64) -> u64 {
    const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;
    let unix_micros = pg_micros.saturating_add(PG_EPOCH_OFFSET_MICROS);
    unix_micros.max(0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_type_try_from() {
        assert_eq!(MessageType::try_from(b'B').unwrap(), MessageType::Begin);
        assert_eq!(MessageType::try_from(b'C').unwrap(), MessageType::Commit);
        assert_eq!(MessageType::try_from(b'I').unwrap(), MessageType::Insert);
        assert!(MessageType::try_from(b'X').is_err());
    }

    #[test]
    fn test_replica_identity_from() {
        assert_eq!(ReplicaIdentity::from(b'd'), ReplicaIdentity::Default);
        assert_eq!(ReplicaIdentity::from(b'f'), ReplicaIdentity::Full);
        assert_eq!(ReplicaIdentity::from(b'n'), ReplicaIdentity::Nothing);
        assert_eq!(ReplicaIdentity::from(b'i'), ReplicaIdentity::Index);
    }

    #[test]
    fn test_decode_begin() {
        let mut decoder = PgOutputDecoder::new();

        // Construct a Begin message:
        // Type: 'B'
        // Final LSN: 8 bytes
        // Timestamp: 8 bytes
        // XID: 4 bytes
        let mut msg = vec![b'B'];
        msg.extend_from_slice(&100u64.to_be_bytes()); // final_lsn
        msg.extend_from_slice(&1234567890i64.to_be_bytes()); // timestamp
        msg.extend_from_slice(&42u32.to_be_bytes()); // xid

        let result = decoder.decode_message(&msg).unwrap();

        match result {
            PgOutputMessage::Begin { final_lsn, timestamp, xid } => {
                assert_eq!(final_lsn, 100);
                assert_eq!(timestamp, 1234567890);
                assert_eq!(xid, 42);
            }
            _ => panic!("Expected Begin message"),
        }
    }

    #[test]
    fn test_decode_commit() {
        let mut decoder = PgOutputDecoder::new();

        let mut msg = vec![b'C'];
        msg.push(0); // flags
        msg.extend_from_slice(&200u64.to_be_bytes()); // commit_lsn
        msg.extend_from_slice(&250u64.to_be_bytes()); // end_lsn
        msg.extend_from_slice(&1234567890i64.to_be_bytes()); // timestamp

        let result = decoder.decode_message(&msg).unwrap();

        match result {
            PgOutputMessage::Commit { commit_lsn, end_lsn, .. } => {
                assert_eq!(commit_lsn, 200);
                assert_eq!(end_lsn, 250);
            }
            _ => panic!("Expected Commit message"),
        }
    }

    #[test]
    fn test_pg_timestamp_to_system_time() {
        // Test with timestamp 0 (2000-01-01 00:00:00)
        let st = pg_timestamp_to_system_time(0);
        let duration = st.duration_since(UNIX_EPOCH).unwrap();
        // Should be 946684800 seconds
        assert_eq!(duration.as_secs(), 946_684_800);

        // Test with a positive timestamp
        let st2 = pg_timestamp_to_system_time(1_000_000); // 1 second after PG epoch
        let duration2 = st2.duration_since(UNIX_EPOCH).unwrap();
        assert_eq!(duration2.as_secs(), 946_684_801);
    }

    #[test]
    fn test_relation_column_is_key() {
        let key_col = RelationColumn {
            flags: 1,
            name: "id".to_string(),
            type_oid: 23,
            type_modifier: -1,
        };
        assert!(key_col.is_key());

        let non_key_col = RelationColumn {
            flags: 0,
            name: "name".to_string(),
            type_oid: 25,
            type_modifier: -1,
        };
        assert!(!non_key_col.is_key());
    }
}
