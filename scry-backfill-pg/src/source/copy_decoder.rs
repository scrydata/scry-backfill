//! PostgreSQL COPY binary format decoder.
//!
//! This module decodes the binary format used by COPY TO STDOUT WITH (FORMAT binary).
//!
//! Binary format structure:
//! ```text
//! Header:
//!   - 11 bytes: signature "PGCOPY\n\377\r\n\0"
//!   - 4 bytes: flags (big-endian i32)
//!   - 4 bytes: header extension length (big-endian i32)
//!   - N bytes: header extension data (if length > 0)
//!
//! Tuples (repeated):
//!   - 2 bytes: field count (big-endian i16, -1 = end of data)
//!   For each field:
//!     - 4 bytes: field length (big-endian i32, -1 = NULL)
//!     - N bytes: field data (if length >= 0)
//!
//! Trailer:
//!   - 2 bytes: -1 (indicating end of data)
//! ```

use anyhow::{anyhow, Result};
use bytes::{Buf, BytesMut};
use scry_protocol::database_event::{
    ColumnValue, DatabaseEvent, DatabaseEventBuilder, OperationType, Row as DbRow, TypeTag,
};
use tracing::{debug, trace, warn};

use crate::types::oid;

/// COPY binary format signature
const COPY_SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

/// State of the COPY binary decoder
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecoderState {
    /// Waiting for header
    WaitingForHeader,
    /// Header extension being read
    ReadingHeaderExtension { remaining: usize },
    /// Ready to read tuples
    ReadingTuples,
    /// End of data reached
    Done,
}

/// Column metadata for the COPY decoder.
#[derive(Debug, Clone)]
pub struct CopyColumnMeta {
    /// Column name
    pub name: String,
    /// PostgreSQL type OID
    pub type_oid: u32,
    /// TypeTag for fast dispatch
    pub type_tag: TypeTag,
}

/// Table context for producing DatabaseEvents.
#[derive(Debug, Clone)]
pub struct CopyTableContext {
    /// Schema name
    pub schema: String,
    /// Table name
    pub table: String,
    /// Column metadata
    pub columns: Vec<CopyColumnMeta>,
    /// LSN position for the snapshot
    pub position: u64,
    /// Transaction ID (optional)
    pub transaction_id: u64,
}

impl CopyTableContext {
    /// Create a new table context.
    pub fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            columns: Vec::new(),
            position: 0,
            transaction_id: 0,
        }
    }

    /// Add a column to the context.
    pub fn add_column(&mut self, name: impl Into<String>, type_oid: u32) {
        let type_tag = oid::to_type_tag(type_oid);
        self.columns.push(CopyColumnMeta {
            name: name.into(),
            type_oid,
            type_tag,
        });
    }

    /// Set the replication position (LSN).
    pub fn with_position(mut self, position: u64) -> Self {
        self.position = position;
        self
    }

    /// Set the transaction ID.
    pub fn with_transaction_id(mut self, xid: u64) -> Self {
        self.transaction_id = xid;
        self
    }

    /// Get column names.
    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    /// Get column type OIDs.
    pub fn column_type_oids(&self) -> Vec<u32> {
        self.columns.iter().map(|c| c.type_oid).collect()
    }
}

/// COPY binary format decoder that emits DatabaseEvents with preserved binary data.
///
/// This decoder preserves raw PostgreSQL binary format bytes in `ColumnValue.data`
/// for zero-copy efficiency on the high-throughput COPY path.
pub struct CopyBinaryDecoder {
    /// Internal buffer for accumulated data
    buffer: BytesMut,
    /// Current decoder state
    state: DecoderState,
    /// Table context for producing events
    context: CopyTableContext,
    /// Number of rows decoded
    rows_decoded: u64,
    /// Total bytes processed
    bytes_processed: u64,
}

impl CopyBinaryDecoder {
    /// Create a new decoder with the given table context.
    ///
    /// The context provides schema, table name, and column metadata needed
    /// to produce DatabaseEvents.
    pub fn new(context: CopyTableContext) -> Self {
        debug!(
            schema = %context.schema,
            table = %context.table,
            num_columns = context.columns.len(),
            "Created CopyBinaryDecoder"
        );
        Self {
            buffer: BytesMut::with_capacity(64 * 1024), // 64KB initial buffer
            state: DecoderState::WaitingForHeader,
            context,
            rows_decoded: 0,
            bytes_processed: 0,
        }
    }

    /// Create a new decoder from column type OIDs (for backward compatibility).
    ///
    /// Column names will be generated as "col_0", "col_1", etc.
    pub fn from_type_oids(schema: &str, table: &str, type_oids: Vec<u32>) -> Self {
        let mut context = CopyTableContext::new(schema, table);
        for (i, type_oid) in type_oids.iter().enumerate() {
            context.add_column(format!("col_{}", i), *type_oid);
        }
        Self::new(context)
    }

    /// Feed data from the COPY stream into the decoder.
    pub fn feed(&mut self, data: &[u8]) {
        self.buffer.extend_from_slice(data);
        self.bytes_processed += data.len() as u64;
    }

    /// Try to decode the next row as a DatabaseEvent.
    ///
    /// Returns:
    /// - `Ok(Some(event))` if a complete row was decoded
    /// - `Ok(None)` if more data is needed or end of data was reached
    /// - `Err(e)` if there was a decode error
    pub fn decode_event(&mut self) -> Result<Option<DatabaseEvent>> {
        loop {
            match self.state {
                DecoderState::WaitingForHeader => {
                    if !self.try_parse_header()? {
                        return Ok(None);
                    }
                }
                DecoderState::ReadingHeaderExtension { remaining } => {
                    if self.buffer.len() < remaining {
                        return Ok(None);
                    }
                    // Skip header extension data
                    self.buffer.advance(remaining);
                    self.state = DecoderState::ReadingTuples;
                    debug!("Header extension read, ready for tuples");
                }
                DecoderState::ReadingTuples => {
                    return self.try_decode_tuple_as_event();
                }
                DecoderState::Done => {
                    return Ok(None);
                }
            }
        }
    }

    /// Check if the decoder has reached the end of data.
    pub fn is_done(&self) -> bool {
        self.state == DecoderState::Done
    }

    /// Get the number of rows decoded so far.
    pub fn rows_decoded(&self) -> u64 {
        self.rows_decoded
    }

    /// Get the total bytes processed so far.
    pub fn bytes_processed(&self) -> u64 {
        self.bytes_processed
    }

    /// Get the table context.
    pub fn context(&self) -> &CopyTableContext {
        &self.context
    }

    /// Update the position (LSN) for subsequent events.
    pub fn set_position(&mut self, position: u64) {
        self.context.position = position;
    }

    /// Try to parse the COPY header.
    ///
    /// Returns true if header was successfully parsed, false if more data is needed.
    fn try_parse_header(&mut self) -> Result<bool> {
        // Need at least signature (11) + flags (4) + extension length (4) = 19 bytes
        if self.buffer.len() < 19 {
            return Ok(false);
        }

        // Verify signature
        if &self.buffer[..COPY_SIGNATURE.len()] != COPY_SIGNATURE {
            return Err(anyhow!(
                "Invalid COPY binary signature. Expected PGCOPY header."
            ));
        }

        // Skip signature
        self.buffer.advance(COPY_SIGNATURE.len());

        // Read flags
        let flags = self.buffer.get_i32();
        if flags != 0 {
            // Bit 16 = OID column present (PostgreSQL < 12)
            if flags & (1 << 16) != 0 {
                warn!("COPY data contains OID column (deprecated in PostgreSQL 12+)");
            }
            // Other flags are reserved
            if flags & !(1 << 16) != 0 {
                warn!(flags, "Unknown COPY flags set");
            }
        }

        // Read header extension length
        let extension_len = self.buffer.get_i32() as usize;

        if extension_len > 0 {
            debug!(extension_len, "COPY header has extension data");
            self.state = DecoderState::ReadingHeaderExtension {
                remaining: extension_len,
            };
        } else {
            self.state = DecoderState::ReadingTuples;
            debug!("COPY header parsed, ready for tuples");
        }

        Ok(true)
    }

    /// Try to decode a single tuple (row) as a DatabaseEvent with raw binary data.
    ///
    /// Returns Ok(Some(event)) if successful, Ok(None) if more data needed.
    fn try_decode_tuple_as_event(&mut self) -> Result<Option<DatabaseEvent>> {
        // Need at least 2 bytes for field count
        if self.buffer.len() < 2 {
            return Ok(None);
        }

        // Peek at field count without consuming
        let field_count = i16::from_be_bytes([self.buffer[0], self.buffer[1]]);

        // Check for end of data marker
        if field_count == -1 {
            self.buffer.advance(2);
            self.state = DecoderState::Done;
            debug!(rows = self.rows_decoded, "COPY data end marker reached");
            return Ok(None);
        }

        let num_fields = field_count as usize;
        let num_columns = self.context.columns.len();

        // Validate field count matches expected columns
        if num_fields != num_columns {
            // Some PostgreSQL versions may include OID column
            if num_fields == num_columns + 1 {
                warn!("Tuple has extra column (possibly OID), will skip first column");
            } else {
                return Err(anyhow!(
                    "Column count mismatch: tuple has {} fields, expected {}",
                    num_fields,
                    num_columns
                ));
            }
        }

        // Calculate total bytes needed for this tuple
        let tuple_size = self.calculate_tuple_size(num_fields)?;
        if tuple_size.is_none() {
            // Need more data
            return Ok(None);
        }

        // Now we have enough data, consume the field count
        self.buffer.advance(2);

        // Decode each field, preserving raw binary bytes
        let mut values = Vec::with_capacity(num_columns);
        let skip_first = num_fields > num_columns;

        for i in 0..num_fields {
            let field_len = self.buffer.get_i32();

            if field_len == -1 {
                // NULL value
                if !skip_first || i > 0 {
                    values.push(ColumnValue::null());
                }
            } else {
                let field_len = field_len as usize;

                if skip_first && i == 0 {
                    // Skip OID column
                    self.buffer.advance(field_len);
                    continue;
                }

                let type_idx = if skip_first { i - 1 } else { i };
                let col_meta = &self.context.columns[type_idx];

                // Preserve raw binary bytes - this is the key for zero-copy!
                let field_data = self.buffer[..field_len].to_vec();
                self.buffer.advance(field_len);

                values.push(ColumnValue::from_pg_binary(
                    col_meta.type_tag,
                    col_meta.type_oid,
                    field_data,
                ));
            }
        }

        self.rows_decoded += 1;

        trace!(
            row_num = self.rows_decoded,
            num_values = values.len(),
            "Decoded row as DatabaseEvent"
        );

        // Build the DatabaseEvent
        let event = DatabaseEventBuilder::new(
            OperationType::SnapshotRow,
            &self.context.schema,
            &self.context.table,
        )
        .position(self.context.position)
        .transaction_id(self.context.transaction_id)
        .columns(self.context.column_names())
        .new_row(DbRow::new(values))
        .build();

        Ok(Some(event))
    }

    /// Calculate the total size of a tuple, or None if more data is needed.
    fn calculate_tuple_size(&self, num_fields: usize) -> Result<Option<usize>> {
        // We need 2 bytes for field count + variable per-field data
        let mut offset = 2; // Start after field count

        for _ in 0..num_fields {
            // Need 4 bytes for field length
            if self.buffer.len() < offset + 4 {
                return Ok(None);
            }

            let field_len = i32::from_be_bytes([
                self.buffer[offset],
                self.buffer[offset + 1],
                self.buffer[offset + 2],
                self.buffer[offset + 3],
            ]);

            offset += 4;

            if field_len > 0 {
                let len = field_len as usize;
                if self.buffer.len() < offset + len {
                    return Ok(None);
                }
                offset += len;
            }
        }

        Ok(Some(offset))
    }

    /// Get remaining buffered data (useful for debugging).
    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }
}

/// Builder for CopyBinaryDecoder with full table context.
pub struct CopyBinaryDecoderBuilder {
    context: CopyTableContext,
}

impl CopyBinaryDecoderBuilder {
    /// Create a new builder for the given table.
    pub fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            context: CopyTableContext::new(schema, table),
        }
    }

    /// Add a column with name and type OID.
    pub fn add_column(mut self, name: impl Into<String>, type_oid: u32) -> Self {
        self.context.add_column(name, type_oid);
        self
    }

    /// Add multiple columns from an iterator of (name, type_oid) pairs.
    pub fn add_columns<S: Into<String>>(
        mut self,
        columns: impl IntoIterator<Item = (S, u32)>,
    ) -> Self {
        for (name, type_oid) in columns {
            self.context.add_column(name, type_oid);
        }
        self
    }

    /// Set the replication position (LSN).
    pub fn position(mut self, position: u64) -> Self {
        self.context.position = position;
        self
    }

    /// Set the transaction ID.
    pub fn transaction_id(mut self, xid: u64) -> Self {
        self.context.transaction_id = xid;
        self
    }

    /// Build the decoder.
    pub fn build(self) -> CopyBinaryDecoder {
        CopyBinaryDecoder::new(self.context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scry_protocol::database_event::OperationType;

    fn make_copy_header() -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(COPY_SIGNATURE);
        data.extend_from_slice(&0i32.to_be_bytes()); // flags
        data.extend_from_slice(&0i32.to_be_bytes()); // extension length
        data
    }

    fn make_tuple_i32(value: i32) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&1i16.to_be_bytes()); // 1 field
        data.extend_from_slice(&4i32.to_be_bytes()); // 4 bytes
        data.extend_from_slice(&value.to_be_bytes());
        data
    }

    fn make_tuple_null() -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&1i16.to_be_bytes()); // 1 field
        data.extend_from_slice(&(-1i32).to_be_bytes()); // NULL
        data
    }

    fn make_end_marker() -> Vec<u8> {
        (-1i16).to_be_bytes().to_vec()
    }

    fn make_int4_decoder() -> CopyBinaryDecoder {
        CopyBinaryDecoderBuilder::new("public", "test_table")
            .add_column("id", oid::INT4)
            .build()
    }

    #[test]
    fn test_decode_header() {
        let mut decoder = make_int4_decoder();
        let header = make_copy_header();

        decoder.feed(&header);
        let result = decoder.decode_event().unwrap();

        assert!(result.is_none()); // No tuple yet, but header should be parsed
        assert_eq!(decoder.state, DecoderState::ReadingTuples);
    }

    #[test]
    fn test_decode_single_int() {
        let mut decoder = make_int4_decoder();

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(42));
        data.extend(make_end_marker());

        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        assert_eq!(event.operation, OperationType::SnapshotRow);
        assert_eq!(event.schema, "public");
        assert_eq!(event.table, "test_table");

        let row = event.new_row.unwrap();
        assert_eq!(row.values.len(), 1);
        assert!(!row.values[0].is_null());
        assert_eq!(row.values[0].type_tag, TypeTag::Int32);
        assert_eq!(row.values[0].type_oid, oid::INT4);
        // Verify raw binary data is preserved
        assert_eq!(row.values[0].as_bytes(), Some(&42i32.to_be_bytes()[..]));

        // Should return None after end marker
        let end = decoder.decode_event().unwrap();
        assert!(end.is_none());
        assert!(decoder.is_done());
    }

    #[test]
    fn test_decode_null() {
        let mut decoder = make_int4_decoder();

        let mut data = make_copy_header();
        data.extend(make_tuple_null());
        data.extend(make_end_marker());

        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let row = event.new_row.unwrap();
        assert_eq!(row.values.len(), 1);
        assert!(row.values[0].is_null());
    }

    #[test]
    fn test_decode_multiple_rows() {
        let mut decoder = make_int4_decoder();

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(1));
        data.extend(make_tuple_i32(2));
        data.extend(make_tuple_i32(3));
        data.extend(make_end_marker());

        decoder.feed(&data);

        for expected in [1i32, 2, 3] {
            let event = decoder.decode_event().unwrap().unwrap();
            let row = event.new_row.unwrap();
            let bytes = row.values[0].as_bytes().unwrap();
            let value = i32::from_be_bytes(bytes.try_into().unwrap());
            assert_eq!(value, expected);
        }

        assert!(decoder.decode_event().unwrap().is_none());
        assert!(decoder.is_done());
        assert_eq!(decoder.rows_decoded(), 3);
    }

    #[test]
    fn test_decode_incremental() {
        let mut decoder = make_int4_decoder();

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(42));
        data.extend(make_end_marker());

        // Feed data in small chunks
        for chunk in data.chunks(5) {
            decoder.feed(chunk);
            // Try to decode, may return None if not enough data
            while decoder.decode_event().ok().flatten().is_some() {}
        }

        // Should have decoded one row
        assert_eq!(decoder.rows_decoded(), 1);
        assert!(decoder.is_done());
    }

    #[test]
    fn test_invalid_signature() {
        let mut decoder = make_int4_decoder();

        let mut data = Vec::new();
        data.extend_from_slice(b"NOT_A_COPY_HEADER!");
        data.extend_from_slice(&0i32.to_be_bytes());
        data.extend_from_slice(&0i32.to_be_bytes());

        decoder.feed(&data);
        let result = decoder.decode_event();

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("signature"));
    }

    #[test]
    fn test_builder() {
        let decoder = CopyBinaryDecoderBuilder::new("public", "users")
            .add_column("id", oid::INT4)
            .add_column("name", oid::TEXT)
            .add_columns([("score", oid::FLOAT4), ("rank", oid::FLOAT8)])
            .position(12345)
            .transaction_id(100)
            .build();

        assert_eq!(decoder.context.columns.len(), 4);
        assert_eq!(decoder.context.schema, "public");
        assert_eq!(decoder.context.table, "users");
        assert_eq!(decoder.context.position, 12345);
        assert_eq!(decoder.context.transaction_id, 100);
    }

    #[test]
    fn test_decode_text_value() {
        let mut decoder = CopyBinaryDecoderBuilder::new("public", "test")
            .add_column("name", oid::TEXT)
            .build();

        let mut data = make_copy_header();
        // Add tuple with text "hello"
        data.extend_from_slice(&1i16.to_be_bytes()); // 1 field
        data.extend_from_slice(&5i32.to_be_bytes()); // 5 bytes
        data.extend_from_slice(b"hello");
        data.extend(make_end_marker());

        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let row = event.new_row.unwrap();
        assert_eq!(row.values[0].type_tag, TypeTag::Text);
        assert_eq!(row.values[0].as_bytes(), Some(b"hello".as_slice()));
    }

    #[test]
    fn test_decode_multi_column_row() {
        let mut decoder = CopyBinaryDecoderBuilder::new("public", "users")
            .add_column("id", oid::INT4)
            .add_column("name", oid::TEXT)
            .add_column("active", oid::BOOL)
            .build();

        let mut data = make_copy_header();

        // Tuple: (42, "test", true)
        data.extend_from_slice(&3i16.to_be_bytes()); // 3 fields

        // INT4: 42
        data.extend_from_slice(&4i32.to_be_bytes());
        data.extend_from_slice(&42i32.to_be_bytes());

        // TEXT: "test"
        data.extend_from_slice(&4i32.to_be_bytes());
        data.extend_from_slice(b"test");

        // BOOL: true
        data.extend_from_slice(&1i32.to_be_bytes());
        data.push(1);

        data.extend(make_end_marker());

        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        assert_eq!(event.columns, vec!["id", "name", "active"]);

        let row = event.new_row.unwrap();
        assert_eq!(row.values.len(), 3);

        // Check raw binary is preserved
        assert_eq!(row.values[0].type_tag, TypeTag::Int32);
        assert_eq!(row.values[0].as_bytes(), Some(&42i32.to_be_bytes()[..]));

        assert_eq!(row.values[1].type_tag, TypeTag::Text);
        assert_eq!(row.values[1].as_bytes(), Some(b"test".as_slice()));

        assert_eq!(row.values[2].type_tag, TypeTag::Bool);
        assert_eq!(row.values[2].as_bytes(), Some(&[1u8][..]));
    }

    #[test]
    fn test_from_type_oids() {
        let decoder = CopyBinaryDecoder::from_type_oids(
            "myschema",
            "mytable",
            vec![oid::INT4, oid::TEXT],
        );

        assert_eq!(decoder.context.schema, "myschema");
        assert_eq!(decoder.context.table, "mytable");
        assert_eq!(decoder.context.columns.len(), 2);
        assert_eq!(decoder.context.columns[0].name, "col_0");
        assert_eq!(decoder.context.columns[1].name, "col_1");
    }
}
