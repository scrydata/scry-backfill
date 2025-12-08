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

use anyhow::{anyhow, Context, Result};
use bytes::{Buf, BytesMut};
use scry_backfill_core::protocol::{Row, Value};
use tracing::{debug, trace, warn};

use crate::types::decode_pg_binary;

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

/// COPY binary format decoder for streaming row decoding
pub struct CopyBinaryDecoder {
    /// Internal buffer for accumulated data
    buffer: BytesMut,
    /// Current decoder state
    state: DecoderState,
    /// Column type OIDs (from table metadata)
    column_types: Vec<u32>,
    /// Number of rows decoded
    rows_decoded: u64,
    /// Total bytes processed
    bytes_processed: u64,
}

impl CopyBinaryDecoder {
    /// Create a new decoder with the given column type OIDs.
    ///
    /// The type OIDs should be in the same order as the columns in the COPY output.
    pub fn new(column_types: Vec<u32>) -> Self {
        debug!(
            num_columns = column_types.len(),
            "Created CopyBinaryDecoder"
        );
        Self {
            buffer: BytesMut::with_capacity(64 * 1024), // 64KB initial buffer
            state: DecoderState::WaitingForHeader,
            column_types,
            rows_decoded: 0,
            bytes_processed: 0,
        }
    }

    /// Feed data from the COPY stream into the decoder.
    pub fn feed(&mut self, data: &[u8]) {
        self.buffer.extend_from_slice(data);
        self.bytes_processed += data.len() as u64;
    }

    /// Try to decode the next row.
    ///
    /// Returns:
    /// - `Ok(Some(row))` if a complete row was decoded
    /// - `Ok(None)` if more data is needed or end of data was reached
    /// - `Err(e)` if there was a decode error
    pub fn decode_row(&mut self) -> Result<Option<Row>> {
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
                    return self.try_decode_tuple();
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

    /// Try to decode a single tuple (row).
    ///
    /// Returns Ok(Some(row)) if successful, Ok(None) if more data needed.
    fn try_decode_tuple(&mut self) -> Result<Option<Row>> {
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

        // Validate field count matches expected columns
        if num_fields != self.column_types.len() {
            // Some PostgreSQL versions may include OID column
            if num_fields == self.column_types.len() + 1 {
                warn!("Tuple has extra column (possibly OID), will skip first column");
            } else {
                return Err(anyhow!(
                    "Column count mismatch: tuple has {} fields, expected {}",
                    num_fields,
                    self.column_types.len()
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

        // Decode each field
        let mut values = Vec::with_capacity(self.column_types.len());
        let skip_first = num_fields > self.column_types.len();

        for i in 0..num_fields {
            let field_len = self.buffer.get_i32();

            if field_len == -1 {
                // NULL value
                if !skip_first || i > 0 {
                    values.push(Value::Null);
                }
            } else {
                let field_len = field_len as usize;
                let field_data = &self.buffer[..field_len];

                if skip_first && i == 0 {
                    // Skip OID column
                    self.buffer.advance(field_len);
                    continue;
                }

                let type_idx = if skip_first { i - 1 } else { i };
                let type_oid = self.column_types[type_idx];

                let value = decode_pg_binary(field_data, type_oid)
                    .with_context(|| format!("Failed to decode column {} (type OID {})", type_idx, type_oid))?;

                values.push(value);
                self.buffer.advance(field_len);
            }
        }

        self.rows_decoded += 1;

        trace!(
            row_num = self.rows_decoded,
            num_values = values.len(),
            "Decoded row"
        );

        Ok(Some(Row::new(values)))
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

/// Builder for CopyBinaryDecoder that can derive column types from metadata.
pub struct CopyBinaryDecoderBuilder {
    column_types: Vec<u32>,
}

impl CopyBinaryDecoderBuilder {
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

    /// Build the decoder.
    pub fn build(self) -> CopyBinaryDecoder {
        CopyBinaryDecoder::new(self.column_types)
    }
}

impl Default for CopyBinaryDecoderBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn test_decode_header() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]); // INT4
        let header = make_copy_header();

        decoder.feed(&header);
        let result = decoder.decode_row().unwrap();

        assert!(result.is_none()); // No tuple yet, but header should be parsed
        assert_eq!(decoder.state, DecoderState::ReadingTuples);
    }

    #[test]
    fn test_decode_single_int() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]); // INT4

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(42));
        data.extend(make_end_marker());

        decoder.feed(&data);

        let row = decoder.decode_row().unwrap().unwrap();
        assert_eq!(row.values.len(), 1);
        assert_eq!(row.values[0], Value::Int32(42));

        // Should return None after end marker
        let end = decoder.decode_row().unwrap();
        assert!(end.is_none());
        assert!(decoder.is_done());
    }

    #[test]
    fn test_decode_null() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]); // INT4

        let mut data = make_copy_header();
        data.extend(make_tuple_null());
        data.extend(make_end_marker());

        decoder.feed(&data);

        let row = decoder.decode_row().unwrap().unwrap();
        assert_eq!(row.values.len(), 1);
        assert_eq!(row.values[0], Value::Null);
    }

    #[test]
    fn test_decode_multiple_rows() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]); // INT4

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(1));
        data.extend(make_tuple_i32(2));
        data.extend(make_tuple_i32(3));
        data.extend(make_end_marker());

        decoder.feed(&data);

        for expected in [1, 2, 3] {
            let row = decoder.decode_row().unwrap().unwrap();
            assert_eq!(row.values[0], Value::Int32(expected));
        }

        assert!(decoder.decode_row().unwrap().is_none());
        assert!(decoder.is_done());
        assert_eq!(decoder.rows_decoded(), 3);
    }

    #[test]
    fn test_decode_incremental() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]); // INT4

        let mut data = make_copy_header();
        data.extend(make_tuple_i32(42));
        data.extend(make_end_marker());

        // Feed data in small chunks
        for chunk in data.chunks(5) {
            decoder.feed(chunk);
            // Try to decode, may return None if not enough data
            while decoder.decode_row().ok().flatten().is_some() {}
        }

        // Should have decoded one row
        assert_eq!(decoder.rows_decoded(), 1);
        assert!(decoder.is_done());
    }

    #[test]
    fn test_invalid_signature() {
        let mut decoder = CopyBinaryDecoder::new(vec![23]);

        let mut data = Vec::new();
        data.extend_from_slice(b"NOT_A_COPY_HEADER!");
        data.extend_from_slice(&0i32.to_be_bytes());
        data.extend_from_slice(&0i32.to_be_bytes());

        decoder.feed(&data);
        let result = decoder.decode_row();

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("signature"));
    }

    #[test]
    fn test_builder() {
        let decoder = CopyBinaryDecoderBuilder::new()
            .add_column(23)  // INT4
            .add_column(25)  // TEXT
            .add_columns([700, 701]) // FLOAT4, FLOAT8
            .build();

        assert_eq!(decoder.column_types.len(), 4);
    }

    #[test]
    fn test_decode_text_value() {
        let mut decoder = CopyBinaryDecoder::new(vec![25]); // TEXT

        let mut data = make_copy_header();
        // Add tuple with text "hello"
        data.extend_from_slice(&1i16.to_be_bytes()); // 1 field
        data.extend_from_slice(&5i32.to_be_bytes()); // 5 bytes
        data.extend_from_slice(b"hello");
        data.extend(make_end_marker());

        decoder.feed(&data);

        let row = decoder.decode_row().unwrap().unwrap();
        assert_eq!(row.values[0], Value::Text("hello".to_string()));
    }

    #[test]
    fn test_decode_multi_column_row() {
        use crate::types::oid;

        let mut decoder = CopyBinaryDecoder::new(vec![oid::INT4, oid::TEXT, oid::BOOL]);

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

        let row = decoder.decode_row().unwrap().unwrap();
        assert_eq!(row.values.len(), 3);
        assert_eq!(row.values[0], Value::Int32(42));
        assert_eq!(row.values[1], Value::Text("test".to_string()));
        assert_eq!(row.values[2], Value::Bool(true));
    }
}
