//! PostgreSQL COPY binary format writer.
//!
//! This module encodes rows in the binary format used by COPY FROM STDIN WITH (FORMAT binary).
//!
//! Binary format structure:
//! ```text
//! Header:
//!   - 11 bytes: signature "PGCOPY\n\377\r\n\0"
//!   - 4 bytes: flags (big-endian i32, 0)
//!   - 4 bytes: header extension length (big-endian i32, 0)
//!
//! Tuples (repeated):
//!   - 2 bytes: field count (big-endian i16)
//!   For each field:
//!     - 4 bytes: field length (big-endian i32, -1 = NULL)
//!     - N bytes: field data (if length >= 0)
//!
//! Trailer:
//!   - 2 bytes: -1 (indicating end of data)
//! ```

use anyhow::{anyhow, Result};
use bytes::{BufMut, Bytes, BytesMut};
use scry_backfill_core::protocol::{Row, Value};
use tracing::{debug, trace};

use crate::types::encode_pg_binary;

/// COPY binary format signature
const COPY_SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

/// Default buffer size for the writer (64KB)
const DEFAULT_BUFFER_SIZE: usize = 65536;

/// Threshold for flushing the buffer (when it exceeds this size)
const FLUSH_THRESHOLD: usize = 32768;

/// COPY binary format writer for encoding rows.
///
/// This writer accumulates rows in a buffer and produces `Bytes` chunks
/// suitable for sending via the COPY protocol.
pub struct CopyBinaryWriter {
    /// Internal buffer for encoded data
    buffer: BytesMut,
    /// Column type OIDs
    column_types: Vec<u32>,
    /// Whether the header has been written
    header_written: bool,
    /// Number of rows written
    rows_written: u64,
    /// Total bytes produced
    bytes_produced: u64,
}

impl CopyBinaryWriter {
    /// Create a new writer with the given column type OIDs.
    ///
    /// The type OIDs should be in the same order as the columns being written.
    pub fn new(column_types: Vec<u32>) -> Self {
        debug!(
            num_columns = column_types.len(),
            "Created CopyBinaryWriter"
        );
        Self {
            buffer: BytesMut::with_capacity(DEFAULT_BUFFER_SIZE),
            column_types,
            header_written: false,
            rows_written: 0,
            bytes_produced: 0,
        }
    }

    /// Write the COPY binary header.
    ///
    /// This is called automatically on the first row, but can be called
    /// explicitly if you need to get the header before any rows.
    pub fn write_header(&mut self) {
        if self.header_written {
            return;
        }

        // Signature
        self.buffer.extend_from_slice(COPY_SIGNATURE);

        // Flags (0 = no OID column, no other options)
        self.buffer.put_i32(0);

        // Header extension length (0 = no extension)
        self.buffer.put_i32(0);

        self.header_written = true;
        debug!("Wrote COPY binary header");
    }

    /// Write a single row.
    ///
    /// Returns the number of bytes written to the buffer for this row.
    pub fn write_row(&mut self, row: &Row) -> Result<usize> {
        if !self.header_written {
            self.write_header();
        }

        let start_len = self.buffer.len();

        // Validate column count
        if row.values.len() != self.column_types.len() {
            return Err(anyhow!(
                "Row has {} values but expected {} columns",
                row.values.len(),
                self.column_types.len()
            ));
        }

        // Field count
        self.buffer.put_i16(row.values.len() as i16);

        // Encode each field (iterate by index to avoid borrow conflict)
        for i in 0..row.values.len() {
            let type_oid = self.column_types[i];
            let value = &row.values[i];
            self.encode_field(value, type_oid)?;
        }

        self.rows_written += 1;
        let bytes_written = self.buffer.len() - start_len;

        trace!(
            row_num = self.rows_written,
            bytes = bytes_written,
            "Wrote row"
        );

        Ok(bytes_written)
    }

    /// Encode a single field value.
    fn encode_field(&mut self, value: &Value, type_oid: u32) -> Result<()> {
        match encode_pg_binary(value, type_oid)? {
            None => {
                // NULL value
                self.buffer.put_i32(-1);
            }
            Some(data) => {
                self.buffer.put_i32(data.len() as i32);
                self.buffer.extend_from_slice(&data);
            }
        }
        Ok(())
    }

    /// Write the COPY binary trailer (end marker).
    ///
    /// This should be called after all rows have been written.
    pub fn write_trailer(&mut self) {
        // End marker: field count = -1
        self.buffer.put_i16(-1);
        debug!(
            rows = self.rows_written,
            bytes = self.buffer.len(),
            "Wrote COPY binary trailer"
        );
    }

    /// Take the current buffer contents as Bytes.
    ///
    /// This clears the internal buffer. Use this to send data to the COPY sink
    /// in chunks.
    pub fn take_bytes(&mut self) -> Bytes {
        let bytes = self.buffer.split().freeze();
        self.bytes_produced += bytes.len() as u64;
        bytes
    }

    /// Check if the buffer should be flushed (exceeds threshold).
    pub fn should_flush(&self) -> bool {
        self.buffer.len() >= FLUSH_THRESHOLD
    }

    /// Get the current buffer size.
    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    /// Get the number of rows written.
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }

    /// Get the total bytes produced.
    pub fn bytes_produced(&self) -> u64 {
        self.bytes_produced + self.buffer.len() as u64
    }

    /// Finalize the writer and return all remaining bytes.
    ///
    /// This writes the trailer and returns all buffered data.
    pub fn finish(mut self) -> Bytes {
        self.write_trailer();
        let bytes = self.buffer.freeze();
        debug!(
            total_rows = self.rows_written,
            total_bytes = self.bytes_produced + bytes.len() as u64,
            "Finalized COPY binary writer"
        );
        bytes
    }

    /// Write multiple rows efficiently.
    ///
    /// Returns the total bytes written.
    pub fn write_rows(&mut self, rows: &[Row]) -> Result<usize> {
        let mut total_bytes = 0;
        for row in rows {
            total_bytes += self.write_row(row)?;
        }
        Ok(total_bytes)
    }
}

/// Builder for CopyBinaryWriter
pub struct CopyBinaryWriterBuilder {
    column_types: Vec<u32>,
}

impl CopyBinaryWriterBuilder {
    /// Create a new builder.
    pub fn new() -> Self {
        Self {
            column_types: Vec::new(),
        }
    }

    /// Add a column with the specified type OID.
    pub fn add_column(mut self, type_oid: u32) -> Self {
        self.column_types.push(type_oid);
        self
    }

    /// Add multiple columns.
    pub fn add_columns(mut self, type_oids: impl IntoIterator<Item = u32>) -> Self {
        self.column_types.extend(type_oids);
        self
    }

    /// Build the writer.
    pub fn build(self) -> CopyBinaryWriter {
        CopyBinaryWriter::new(self.column_types)
    }
}

impl Default for CopyBinaryWriterBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Write rows to a COPY sink.
///
/// This is a helper function that handles the complete COPY workflow:
/// 1. Write header
/// 2. Write all rows in chunks
/// 3. Write trailer
///
/// The callback is invoked for each chunk of data that should be sent.
pub fn write_rows_to_sink<F>(
    rows: &[Row],
    column_types: &[u32],
    mut sink: F,
) -> Result<u64>
where
    F: FnMut(Bytes) -> Result<()>,
{
    let mut writer = CopyBinaryWriter::new(column_types.to_vec());

    for row in rows {
        writer.write_row(row)?;

        // Flush periodically to avoid buffering too much
        if writer.should_flush() {
            let data = writer.take_bytes();
            sink(data)?;
        }
    }

    // Save rows written before consuming writer
    let rows_written = writer.rows_written();

    // Send any remaining data including trailer
    let final_data = writer.finish();
    if !final_data.is_empty() {
        sink(final_data)?;
    }

    Ok(rows_written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::copy_decoder::CopyBinaryDecoder;
    use crate::types::{decode_pg_binary, oid};

    /// Helper to decode a DatabaseEvent back to a Value for comparison in tests.
    fn event_to_values(event: scry_protocol::database_event::DatabaseEvent) -> Vec<Value> {
        event
            .new_row
            .map(|row| {
                row.values
                    .into_iter()
                    .map(|cv| {
                        if cv.is_null() {
                            Value::Null
                        } else if let Some(bytes) = cv.data {
                            decode_pg_binary(&bytes, cv.type_oid).unwrap_or(Value::Bytes(bytes))
                        } else {
                            Value::Null
                        }
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    #[test]
    fn test_write_header() {
        let mut writer = CopyBinaryWriter::new(vec![oid::INT4]);
        writer.write_header();

        let data = writer.take_bytes();
        assert!(data.starts_with(COPY_SIGNATURE));
        assert_eq!(data.len(), COPY_SIGNATURE.len() + 8); // signature + flags + ext_len
    }

    #[test]
    fn test_write_single_int() {
        let mut writer = CopyBinaryWriter::new(vec![oid::INT4]);

        let row = Row::new(vec![Value::Int32(42)]);
        writer.write_row(&row).unwrap();

        let data = writer.finish();

        // Decode and verify
        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", vec![oid::INT4]);
        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let values = event_to_values(event);
        assert_eq!(values[0], Value::Int32(42));

        // Should be done
        assert!(decoder.decode_event().unwrap().is_none());
        assert!(decoder.is_done());
    }

    #[test]
    fn test_write_null() {
        let mut writer = CopyBinaryWriter::new(vec![oid::INT4]);

        let row = Row::new(vec![Value::Null]);
        writer.write_row(&row).unwrap();

        let data = writer.finish();

        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", vec![oid::INT4]);
        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let values = event_to_values(event);
        assert_eq!(values[0], Value::Null);
    }

    #[test]
    fn test_write_multiple_rows() {
        let mut writer = CopyBinaryWriter::new(vec![oid::INT4]);

        for i in 1..=5 {
            let row = Row::new(vec![Value::Int32(i)]);
            writer.write_row(&row).unwrap();
        }

        let rows = writer.rows_written();
        let data = writer.finish();
        assert_eq!(rows, 5);

        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", vec![oid::INT4]);
        decoder.feed(&data);

        for expected in 1..=5 {
            let event = decoder.decode_event().unwrap().unwrap();
            let values = event_to_values(event);
            assert_eq!(values[0], Value::Int32(expected));
        }
    }

    #[test]
    fn test_write_multi_column() {
        let types = vec![oid::INT4, oid::TEXT, oid::BOOL];
        let mut writer = CopyBinaryWriter::new(types.clone());

        let row = Row::new(vec![
            Value::Int32(42),
            Value::Text("hello".to_string()),
            Value::Bool(true),
        ]);
        writer.write_row(&row).unwrap();

        let data = writer.finish();

        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", types);
        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let values = event_to_values(event);
        assert_eq!(values[0], Value::Int32(42));
        assert_eq!(values[1], Value::Text("hello".to_string()));
        assert_eq!(values[2], Value::Bool(true));
    }

    #[test]
    fn test_column_count_mismatch() {
        let mut writer = CopyBinaryWriter::new(vec![oid::INT4, oid::TEXT]);

        // Try to write a row with only one column
        let row = Row::new(vec![Value::Int32(42)]);
        let result = writer.write_row(&row);

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("expected 2 columns"));
    }

    #[test]
    fn test_builder() {
        let writer = CopyBinaryWriterBuilder::new()
            .add_column(oid::INT4)
            .add_column(oid::TEXT)
            .add_columns([oid::FLOAT4, oid::BOOL])
            .build();

        assert_eq!(writer.column_types.len(), 4);
    }

    #[test]
    fn test_write_rows_to_sink() {
        let types = vec![oid::INT4];
        let rows: Vec<Row> = (1..=3)
            .map(|i| Row::new(vec![Value::Int32(i)]))
            .collect();

        let mut collected_data = BytesMut::new();
        let row_count = write_rows_to_sink(&rows, &types, |data| {
            collected_data.extend_from_slice(&data);
            Ok(())
        })
        .unwrap();

        assert_eq!(row_count, 3);

        // Verify we can decode all rows
        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", types);
        decoder.feed(&collected_data);

        for expected in 1..=3 {
            let event = decoder.decode_event().unwrap().unwrap();
            let values = event_to_values(event);
            assert_eq!(values[0], Value::Int32(expected));
        }
    }

    #[test]
    fn test_roundtrip_all_types() {
        let types = vec![
            oid::BOOL,
            oid::INT2,
            oid::INT4,
            oid::INT8,
            oid::FLOAT4,
            oid::FLOAT8,
            oid::TEXT,
            oid::BYTEA,
        ];

        let row = Row::new(vec![
            Value::Bool(true),
            Value::Int16(42),
            Value::Int32(12345),
            Value::Int64(9876543210),
            Value::Float32(3.14),
            Value::Float64(2.71828),
            Value::Text("hello world".to_string()),
            Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
        ]);

        let mut writer = CopyBinaryWriter::new(types.clone());
        writer.write_row(&row).unwrap();
        let data = writer.finish();

        let mut decoder = CopyBinaryDecoder::from_type_oids("test", "test", types);
        decoder.feed(&data);

        let event = decoder.decode_event().unwrap().unwrap();
        let values = event_to_values(event);
        assert_eq!(values, row.values);
    }

    #[test]
    fn test_flush_threshold() {
        let types = vec![oid::TEXT];
        let mut writer = CopyBinaryWriter::new(types);

        // Write enough data to exceed threshold
        let big_text = "x".repeat(40000);
        let row = Row::new(vec![Value::Text(big_text)]);
        writer.write_row(&row).unwrap();

        assert!(writer.should_flush());
    }
}
