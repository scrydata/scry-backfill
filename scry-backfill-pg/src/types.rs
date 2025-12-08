//! PostgreSQL type OID constants and binary encode/decode functions.
//!
//! This module provides:
//! - Type OID constants matching PostgreSQL's pg_type catalog
//! - Binary format encoding/decoding for data transfer
//! - Conversion between PostgreSQL wire format and our Value enum

use anyhow::{anyhow, Context, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use scry_backfill_core::protocol::Value;
use tracing::warn;

/// PostgreSQL type OIDs from pg_type.oid system catalog.
///
/// These are the fixed OIDs that PostgreSQL uses to identify types.
/// Array types are typically the base type OID + a fixed offset, but
/// we define them explicitly for clarity.
pub mod oid {
    // Boolean
    pub const BOOL: u32 = 16;

    // Binary
    pub const BYTEA: u32 = 17;

    // Character types
    pub const CHAR: u32 = 18;
    pub const NAME: u32 = 19;
    pub const TEXT: u32 = 25;
    pub const BPCHAR: u32 = 1042; // blank-padded char
    pub const VARCHAR: u32 = 1043;

    // Integer types
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const INT8: u32 = 20;

    // OID type
    pub const OID: u32 = 26;

    // Floating point
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;

    // Numeric/decimal
    pub const NUMERIC: u32 = 1700;

    // Monetary
    pub const MONEY: u32 = 790;

    // Date/time types
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const TIMETZ: u32 = 1266;

    // JSON types
    pub const JSON: u32 = 114;
    pub const JSONB: u32 = 3802;

    // UUID
    pub const UUID: u32 = 2950;

    // Network types
    pub const CIDR: u32 = 650;
    pub const INET: u32 = 869;
    pub const MACADDR: u32 = 829;
    pub const MACADDR8: u32 = 774;

    // Geometric types
    pub const POINT: u32 = 600;
    pub const LINE: u32 = 628;
    pub const LSEG: u32 = 601;
    pub const BOX: u32 = 603;
    pub const PATH: u32 = 602;
    pub const POLYGON: u32 = 604;
    pub const CIRCLE: u32 = 718;

    // Bit string types
    pub const BIT: u32 = 1560;
    pub const VARBIT: u32 = 1562;

    // XML
    pub const XML: u32 = 142;

    // Range types (PostgreSQL 9.2+)
    pub const INT4RANGE: u32 = 3904;
    pub const INT8RANGE: u32 = 3926;
    pub const NUMRANGE: u32 = 3906;
    pub const TSRANGE: u32 = 3908;
    pub const TSTZRANGE: u32 = 3910;
    pub const DATERANGE: u32 = 3912;

    // Array types (base type + array offset, but we define explicitly)
    pub const BOOL_ARRAY: u32 = 1000;
    pub const BYTEA_ARRAY: u32 = 1001;
    pub const CHAR_ARRAY: u32 = 1002;
    pub const NAME_ARRAY: u32 = 1003;
    pub const INT2_ARRAY: u32 = 1005;
    pub const INT4_ARRAY: u32 = 1007;
    pub const TEXT_ARRAY: u32 = 1009;
    pub const VARCHAR_ARRAY: u32 = 1015;
    pub const INT8_ARRAY: u32 = 1016;
    pub const FLOAT4_ARRAY: u32 = 1021;
    pub const FLOAT8_ARRAY: u32 = 1022;
    pub const OID_ARRAY: u32 = 1028;
    pub const TIMESTAMP_ARRAY: u32 = 1115;
    pub const TIMESTAMPTZ_ARRAY: u32 = 1185;
    pub const DATE_ARRAY: u32 = 1182;
    pub const UUID_ARRAY: u32 = 2951;
    pub const JSON_ARRAY: u32 = 199;
    pub const JSONB_ARRAY: u32 = 3807;

    /// Check if a type OID represents an array type.
    pub fn is_array(type_oid: u32) -> bool {
        matches!(
            type_oid,
            BOOL_ARRAY
                | BYTEA_ARRAY
                | CHAR_ARRAY
                | NAME_ARRAY
                | INT2_ARRAY
                | INT4_ARRAY
                | TEXT_ARRAY
                | VARCHAR_ARRAY
                | INT8_ARRAY
                | FLOAT4_ARRAY
                | FLOAT8_ARRAY
                | OID_ARRAY
                | TIMESTAMP_ARRAY
                | TIMESTAMPTZ_ARRAY
                | DATE_ARRAY
                | UUID_ARRAY
                | JSON_ARRAY
                | JSONB_ARRAY
        )
    }

    /// Get the element type OID for an array type.
    pub fn array_element_type(array_oid: u32) -> Option<u32> {
        match array_oid {
            BOOL_ARRAY => Some(BOOL),
            BYTEA_ARRAY => Some(BYTEA),
            CHAR_ARRAY => Some(CHAR),
            NAME_ARRAY => Some(NAME),
            INT2_ARRAY => Some(INT2),
            INT4_ARRAY => Some(INT4),
            TEXT_ARRAY => Some(TEXT),
            VARCHAR_ARRAY => Some(VARCHAR),
            INT8_ARRAY => Some(INT8),
            FLOAT4_ARRAY => Some(FLOAT4),
            FLOAT8_ARRAY => Some(FLOAT8),
            OID_ARRAY => Some(OID),
            TIMESTAMP_ARRAY => Some(TIMESTAMP),
            TIMESTAMPTZ_ARRAY => Some(TIMESTAMPTZ),
            DATE_ARRAY => Some(DATE),
            UUID_ARRAY => Some(UUID),
            JSON_ARRAY => Some(JSON),
            JSONB_ARRAY => Some(JSONB),
            _ => None,
        }
    }

    /// Convert a PostgreSQL type OID to a TypeTag for the unified event format.
    ///
    /// This enables fast dispatch without parsing the full OID, while preserving
    /// the OID for precise type handling.
    pub fn to_type_tag(type_oid: u32) -> scry_protocol::database_event::TypeTag {
        use scry_protocol::database_event::TypeTag;

        match type_oid {
            // Basic types
            BOOL => TypeTag::Bool,
            INT2 => TypeTag::Int16,
            INT4 | OID => TypeTag::Int32,
            INT8 => TypeTag::Int64,
            FLOAT4 => TypeTag::Float32,
            FLOAT8 => TypeTag::Float64,
            TEXT | VARCHAR | BPCHAR | CHAR | NAME => TypeTag::Text,
            BYTEA => TypeTag::Bytea,

            // JSON types
            JSON => TypeTag::Json,
            JSONB => TypeTag::Jsonb,

            // Other common types
            UUID => TypeTag::Uuid,
            TIMESTAMP => TypeTag::Timestamp,
            TIMESTAMPTZ => TypeTag::TimestampTz,
            DATE => TypeTag::Date,
            TIME => TypeTag::Time,
            TIMETZ => TypeTag::TimeTz,
            INTERVAL => TypeTag::Interval,
            NUMERIC => TypeTag::Numeric,

            // Bit types
            BIT => TypeTag::Bit,
            VARBIT => TypeTag::Varbit,

            // Geometric types
            POINT => TypeTag::Point,
            LINE => TypeTag::Line,
            LSEG => TypeTag::Lseg,
            BOX => TypeTag::Box,
            PATH => TypeTag::Path,
            POLYGON => TypeTag::Polygon,
            CIRCLE => TypeTag::Circle,

            // Network types
            INET => TypeTag::Inet,
            CIDR => TypeTag::Cidr,
            MACADDR => TypeTag::MacAddr,
            MACADDR8 => TypeTag::MacAddr8,

            // Range types
            INT4RANGE => TypeTag::Int4Range,
            INT8RANGE => TypeTag::Int8Range,
            NUMRANGE => TypeTag::NumRange,
            TSRANGE => TypeTag::TsRange,
            TSTZRANGE => TypeTag::TsTzRange,
            DATERANGE => TypeTag::DateRange,

            // Money
            MONEY => TypeTag::Money,

            // XML
            XML => TypeTag::Xml,

            // Array types
            _ if is_array(type_oid) => TypeTag::Array,

            // Unknown/custom types
            _ => TypeTag::Custom,
        }
    }

    /// Convert a TypeTag back to a representative PostgreSQL type OID.
    ///
    /// Note: This returns a canonical OID for each tag. For types with multiple
    /// OIDs (e.g., TEXT/VARCHAR/BPCHAR all map to TypeTag::Text), this returns
    /// the most common one (TEXT=25).
    pub fn from_type_tag(tag: scry_protocol::database_event::TypeTag) -> u32 {
        use scry_protocol::database_event::TypeTag;

        match tag {
            TypeTag::Null => 0, // Special case
            TypeTag::Bool => BOOL,
            TypeTag::Int16 => INT2,
            TypeTag::Int32 => INT4,
            TypeTag::Int64 => INT8,
            TypeTag::Float32 => FLOAT4,
            TypeTag::Float64 => FLOAT8,
            TypeTag::Text => TEXT,
            TypeTag::Bytea => BYTEA,
            TypeTag::Json => JSON,
            TypeTag::Jsonb => JSONB,
            TypeTag::Uuid => UUID,
            TypeTag::Timestamp => TIMESTAMP,
            TypeTag::TimestampTz => TIMESTAMPTZ,
            TypeTag::Date => DATE,
            TypeTag::Time => TIME,
            TypeTag::TimeTz => TIMETZ,
            TypeTag::Interval => INTERVAL,
            TypeTag::Numeric => NUMERIC,
            TypeTag::Bit => BIT,
            TypeTag::Varbit => VARBIT,
            TypeTag::Point => POINT,
            TypeTag::Line => LINE,
            TypeTag::Lseg => LSEG,
            TypeTag::Box => BOX,
            TypeTag::Path => PATH,
            TypeTag::Polygon => POLYGON,
            TypeTag::Circle => CIRCLE,
            TypeTag::Inet => INET,
            TypeTag::Cidr => CIDR,
            TypeTag::MacAddr => MACADDR,
            TypeTag::MacAddr8 => MACADDR8,
            TypeTag::Int4Range => INT4RANGE,
            TypeTag::Int8Range => INT8RANGE,
            TypeTag::NumRange => NUMRANGE,
            TypeTag::TsRange => TSRANGE,
            TypeTag::TsTzRange => TSTZRANGE,
            TypeTag::DateRange => DATERANGE,
            TypeTag::Money => MONEY,
            TypeTag::Xml => XML,
            TypeTag::Array => TEXT_ARRAY, // Default to text array, caller should use actual OID
            TypeTag::ToastUnchanged => 0, // Marker type, use actual OID from ColumnValue
            TypeTag::Custom => 0,         // Custom types need actual OID from metadata
        }
    }
}

/// PostgreSQL epoch offset: microseconds from Unix epoch (1970-01-01) to
/// PostgreSQL epoch (2000-01-01 00:00:00 UTC).
pub const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

/// PostgreSQL epoch offset: days from Unix epoch (1970-01-01) to
/// PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_OFFSET_DAYS: i32 = 10957;

/// Decode a PostgreSQL binary value into our Value enum.
///
/// # Arguments
/// * `data` - The binary data from PostgreSQL
/// * `type_oid` - The PostgreSQL type OID
///
/// # Returns
/// The decoded Value, or an error if decoding fails.
pub fn decode_pg_binary(data: &[u8], type_oid: u32) -> Result<Value> {
    match type_oid {
        oid::BOOL => {
            if data.is_empty() {
                return Err(anyhow!("BOOL value is empty"));
            }
            Ok(Value::Bool(data[0] != 0))
        }

        oid::INT2 => {
            let arr: [u8; 2] = data
                .try_into()
                .map_err(|_| anyhow!("INT2 requires 2 bytes, got {}", data.len()))?;
            Ok(Value::Int16(i16::from_be_bytes(arr)))
        }

        oid::INT4 | oid::OID => {
            let arr: [u8; 4] = data
                .try_into()
                .map_err(|_| anyhow!("INT4 requires 4 bytes, got {}", data.len()))?;
            Ok(Value::Int32(i32::from_be_bytes(arr)))
        }

        oid::INT8 => {
            let arr: [u8; 8] = data
                .try_into()
                .map_err(|_| anyhow!("INT8 requires 8 bytes, got {}", data.len()))?;
            Ok(Value::Int64(i64::from_be_bytes(arr)))
        }

        oid::FLOAT4 => {
            let arr: [u8; 4] = data
                .try_into()
                .map_err(|_| anyhow!("FLOAT4 requires 4 bytes, got {}", data.len()))?;
            Ok(Value::Float32(f32::from_be_bytes(arr)))
        }

        oid::FLOAT8 => {
            let arr: [u8; 8] = data
                .try_into()
                .map_err(|_| anyhow!("FLOAT8 requires 8 bytes, got {}", data.len()))?;
            Ok(Value::Float64(f64::from_be_bytes(arr)))
        }

        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::CHAR | oid::NAME => {
            let s = String::from_utf8(data.to_vec())
                .context("Invalid UTF-8 in text column")?;
            Ok(Value::Text(s))
        }

        oid::BYTEA => Ok(Value::Bytes(data.to_vec())),

        oid::JSON => {
            let s = String::from_utf8(data.to_vec())
                .context("Invalid UTF-8 in JSON column")?;
            Ok(Value::Json(s))
        }

        oid::JSONB => {
            // JSONB has a 1-byte version prefix (always 1 for current PostgreSQL)
            if data.is_empty() {
                return Err(anyhow!("JSONB value is empty"));
            }
            let version = data[0];
            if version != 1 {
                warn!(version, "Unexpected JSONB version, attempting to parse anyway");
            }
            let json_data = if data.len() > 1 { &data[1..] } else { &[] };
            let s = String::from_utf8(json_data.to_vec())
                .context("Invalid UTF-8 in JSONB column")?;
            Ok(Value::Json(s))
        }

        oid::UUID => {
            if data.len() != 16 {
                return Err(anyhow!("UUID requires 16 bytes, got {}", data.len()));
            }
            let uuid = uuid::Uuid::from_slice(data)
                .context("Invalid UUID bytes")?;
            Ok(Value::Uuid(uuid))
        }

        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            let arr: [u8; 8] = data
                .try_into()
                .map_err(|_| anyhow!("TIMESTAMP requires 8 bytes, got {}", data.len()))?;
            let pg_micros = i64::from_be_bytes(arr);
            // Convert from PostgreSQL epoch to Unix epoch
            let unix_micros = pg_micros.saturating_add(PG_EPOCH_OFFSET_MICROS);
            Ok(Value::Timestamp(unix_micros))
        }

        oid::DATE => {
            let arr: [u8; 4] = data
                .try_into()
                .map_err(|_| anyhow!("DATE requires 4 bytes, got {}", data.len()))?;
            let pg_days = i32::from_be_bytes(arr);
            // Convert from PostgreSQL epoch to Unix epoch
            let unix_days = pg_days.saturating_add(PG_EPOCH_OFFSET_DAYS);
            Ok(Value::Date(unix_days))
        }

        oid::NUMERIC => {
            // NUMERIC is stored in a complex format - decode to text representation
            let text = decode_numeric_to_string(data)?;
            Ok(Value::Text(text))
        }

        _ if oid::is_array(type_oid) => {
            decode_pg_array(data, type_oid)
        }

        // Known types stored as raw bytes - these work perfectly for PG-to-PG replication
        // via zero-copy binary passthrough. No warning needed.
        oid::TIME | oid::TIMETZ | oid::INTERVAL => {
            // Time types: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::MONEY => {
            // Monetary type: 8 bytes, locale-dependent display
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::POINT | oid::LINE | oid::LSEG | oid::BOX | oid::PATH | oid::POLYGON | oid::CIRCLE => {
            // Geometric types: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::INET | oid::CIDR | oid::MACADDR | oid::MACADDR8 => {
            // Network types: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::BIT | oid::VARBIT => {
            // Bit string types: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::INT4RANGE | oid::INT8RANGE | oid::NUMRANGE | oid::TSRANGE | oid::TSTZRANGE | oid::DATERANGE => {
            // Range types: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        oid::XML => {
            // XML type: store as bytes, works for PG-to-PG
            Ok(Value::Bytes(data.to_vec()))
        }

        _ => {
            // Truly unknown type (custom/composite) - store as bytes with a debug-level trace
            // This is expected for user-defined types and works fine for PG-to-PG replication
            tracing::debug!(type_oid, "Custom/unknown PostgreSQL type OID, storing as bytes");
            Ok(Value::Bytes(data.to_vec()))
        }
    }
}

/// Encode a Value into PostgreSQL binary format.
///
/// # Arguments
/// * `value` - The value to encode
/// * `type_oid` - The target PostgreSQL type OID
///
/// # Returns
/// `None` for NULL values, `Some(bytes)` for non-NULL values.
pub fn encode_pg_binary(value: &Value, type_oid: u32) -> Result<Option<Vec<u8>>> {
    match value {
        Value::Null => Ok(None),

        Value::Bool(b) => {
            Ok(Some(vec![if *b { 1 } else { 0 }]))
        }

        Value::Int16(i) => {
            Ok(Some(i.to_be_bytes().to_vec()))
        }

        Value::Int32(i) => {
            Ok(Some(i.to_be_bytes().to_vec()))
        }

        Value::Int64(i) => {
            Ok(Some(i.to_be_bytes().to_vec()))
        }

        Value::Float32(f) => {
            Ok(Some(f.to_be_bytes().to_vec()))
        }

        Value::Float64(f) => {
            Ok(Some(f.to_be_bytes().to_vec()))
        }

        Value::Text(s) => {
            // Check if we need to encode as NUMERIC
            if type_oid == oid::NUMERIC {
                return encode_string_to_numeric(s);
            }
            Ok(Some(s.as_bytes().to_vec()))
        }

        Value::Bytes(b) => {
            Ok(Some(b.clone()))
        }

        Value::Json(s) => {
            if type_oid == oid::JSONB {
                // JSONB needs version prefix
                let mut data = Vec::with_capacity(1 + s.len());
                data.push(1); // JSONB version
                data.extend_from_slice(s.as_bytes());
                Ok(Some(data))
            } else {
                Ok(Some(s.as_bytes().to_vec()))
            }
        }

        Value::Uuid(u) => {
            Ok(Some(u.as_bytes().to_vec()))
        }

        Value::Timestamp(unix_micros) => {
            // Convert from Unix epoch to PostgreSQL epoch
            let pg_micros = unix_micros.saturating_sub(PG_EPOCH_OFFSET_MICROS);
            Ok(Some(pg_micros.to_be_bytes().to_vec()))
        }

        Value::Date(unix_days) => {
            // Convert from Unix epoch days to PostgreSQL epoch days
            let pg_days = unix_days.saturating_sub(PG_EPOCH_OFFSET_DAYS);
            Ok(Some(pg_days.to_be_bytes().to_vec()))
        }

        Value::Array(elements) => {
            encode_pg_array(elements, type_oid)
        }
    }
}

/// Decode a PostgreSQL NUMERIC value to a string representation.
///
/// PostgreSQL NUMERIC is stored as:
/// - 2 bytes: number of digits (ndigits)
/// - 2 bytes: weight (position of first digit relative to decimal point)
/// - 2 bytes: sign (0 = positive, 0x4000 = negative, 0xC000 = NaN)
/// - 2 bytes: dscale (number of decimal digits after decimal point)
/// - ndigits * 2 bytes: digits in base 10000
fn decode_numeric_to_string(data: &[u8]) -> Result<String> {
    if data.len() < 8 {
        return Err(anyhow!("NUMERIC requires at least 8 bytes header"));
    }

    let mut buf = Bytes::copy_from_slice(data);

    let ndigits = buf.get_i16() as usize;
    let weight = buf.get_i16();
    let sign = buf.get_u16();
    let dscale = buf.get_u16() as usize;

    // Check for NaN
    if sign == 0xC000 {
        return Ok("NaN".to_string());
    }

    if data.len() < 8 + ndigits * 2 {
        return Err(anyhow!(
            "NUMERIC data too short: expected {} bytes, got {}",
            8 + ndigits * 2,
            data.len()
        ));
    }

    // Read digits (each is a base-10000 digit)
    let mut digits = Vec::with_capacity(ndigits);
    for _ in 0..ndigits {
        digits.push(buf.get_i16());
    }

    if digits.is_empty() {
        return Ok("0".to_string());
    }

    // Build string representation
    let is_negative = sign == 0x4000;
    let mut result = String::new();

    if is_negative {
        result.push('-');
    }

    // Calculate positions
    let decimal_pos = (weight + 1) as i32 * 4; // Position of decimal point from start

    // Build the number string
    let mut digit_str = String::new();
    for (i, &digit) in digits.iter().enumerate() {
        if i == 0 {
            // First digit: no leading zeros
            digit_str.push_str(&format!("{}", digit.abs()));
        } else {
            // Subsequent digits: pad to 4 characters
            digit_str.push_str(&format!("{:04}", digit.abs()));
        }
    }

    // Insert decimal point
    let decimal_idx = decimal_pos as usize;
    if decimal_idx == 0 {
        result.push_str("0.");
        // Pad with zeros if needed
        let needed_zeros = dscale.saturating_sub(digit_str.len());
        for _ in 0..needed_zeros {
            result.push('0');
        }
        result.push_str(&digit_str);
    } else if decimal_idx >= digit_str.len() {
        result.push_str(&digit_str);
        // No decimal point needed or it's beyond our digits
        if dscale > 0 {
            // Pad with trailing zeros and add decimal
            for _ in digit_str.len()..decimal_idx {
                result.push('0');
            }
            if dscale > 0 {
                result.push('.');
                for _ in 0..dscale {
                    result.push('0');
                }
            }
        }
    } else {
        result.push_str(&digit_str[..decimal_idx]);
        if dscale > 0 {
            result.push('.');
            let remaining = &digit_str[decimal_idx..];
            result.push_str(remaining);
            // Pad with zeros if needed
            if remaining.len() < dscale {
                for _ in remaining.len()..dscale {
                    result.push('0');
                }
            }
        }
    }

    Ok(result)
}

/// Encode a string representation of a number to PostgreSQL binary NUMERIC format.
///
/// The format is:
/// - 2 bytes: ndigits (number of base-10000 digits)
/// - 2 bytes: weight (position of first digit relative to decimal point)
/// - 2 bytes: sign (0x0000 = positive, 0x4000 = negative, 0xC000 = NaN)
/// - 2 bytes: dscale (number of decimal digits after decimal point)
/// - ndigits * 2 bytes: base-10000 digits
fn encode_string_to_numeric(s: &str) -> Result<Option<Vec<u8>>> {
    let s = s.trim();

    // Handle special cases
    if s.eq_ignore_ascii_case("nan") {
        let mut buf = BytesMut::with_capacity(8);
        buf.put_i16(0);      // ndigits
        buf.put_i16(0);      // weight
        buf.put_u16(0xC000); // sign = NaN
        buf.put_u16(0);      // dscale
        return Ok(Some(buf.to_vec()));
    }

    // Handle zero
    if s == "0" || s == "0.0" || s == "-0" || s == "-0.0" {
        let mut buf = BytesMut::with_capacity(8);
        buf.put_i16(0);      // ndigits
        buf.put_i16(0);      // weight
        buf.put_u16(0x0000); // sign = positive
        buf.put_u16(0);      // dscale
        return Ok(Some(buf.to_vec()));
    }

    // Parse sign
    let (is_negative, s) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };

    // Split into integer and fractional parts
    let (int_part, frac_part) = if let Some(dot_pos) = s.find('.') {
        (&s[..dot_pos], &s[dot_pos + 1..])
    } else {
        (s, "")
    };

    // Remove leading zeros from integer part (but keep at least one digit)
    let int_part = int_part.trim_start_matches('0');
    let int_part = if int_part.is_empty() { "0" } else { int_part };

    // Calculate dscale (number of decimal places)
    let dscale = frac_part.len() as u16;

    // Combine integer and fractional parts, padding fractional to multiple of 4
    let frac_padded_len = ((frac_part.len() + 3) / 4) * 4;
    let mut full_digits = String::with_capacity(int_part.len() + frac_padded_len);

    // Pad integer part to multiple of 4 from the left
    let int_pad = (4 - (int_part.len() % 4)) % 4;
    for _ in 0..int_pad {
        full_digits.push('0');
    }
    full_digits.push_str(int_part);
    full_digits.push_str(frac_part);

    // Pad fractional part to multiple of 4
    let frac_pad = (4 - (frac_part.len() % 4)) % 4;
    for _ in 0..frac_pad {
        full_digits.push('0');
    }

    // Convert to base-10000 digits
    let mut digits: Vec<i16> = Vec::new();
    for chunk in full_digits.as_bytes().chunks(4) {
        let chunk_str = std::str::from_utf8(chunk).unwrap_or("0000");
        let digit: i16 = chunk_str.parse().unwrap_or(0);
        digits.push(digit);
    }

    // Remove leading zero digits (but track how many we remove)
    let leading_zeros = digits.iter().take_while(|&&d| d == 0).count();
    let digits: Vec<i16> = digits.into_iter().skip(leading_zeros).collect();

    // Remove trailing zero digits only from the fractional part
    let int_digit_count = (int_part.len() + int_pad) / 4;
    let digits = if digits.len() > int_digit_count.saturating_sub(leading_zeros) {
        let min_keep = int_digit_count.saturating_sub(leading_zeros);
        let mut trimmed = digits;
        while trimmed.len() > min_keep && trimmed.last() == Some(&0) {
            trimmed.pop();
        }
        trimmed
    } else {
        digits
    };

    // If all digits are zero, return zero
    if digits.is_empty() || digits.iter().all(|&d| d == 0) {
        let mut buf = BytesMut::with_capacity(8);
        buf.put_i16(0);      // ndigits
        buf.put_i16(0);      // weight
        buf.put_u16(0x0000); // sign
        buf.put_u16(dscale); // dscale
        return Ok(Some(buf.to_vec()));
    }

    // Calculate weight: position of first digit relative to decimal point
    // Weight is the exponent of the first base-10000 digit
    // For integer 12345, padded to 00012345, we have digits [1, 2345]
    // The "1" represents 1 * 10000^1, so weight = 1
    let total_int_groups = (int_part.len() + int_pad) / 4;
    let weight = (total_int_groups as i16) - 1 - (leading_zeros as i16);

    // Build the buffer
    let ndigits = digits.len() as i16;
    let sign: u16 = if is_negative { 0x4000 } else { 0x0000 };

    let mut buf = BytesMut::with_capacity(8 + digits.len() * 2);
    buf.put_i16(ndigits);
    buf.put_i16(weight);
    buf.put_u16(sign);
    buf.put_u16(dscale);

    for digit in digits {
        buf.put_i16(digit);
    }

    Ok(Some(buf.to_vec()))
}

/// Decode a PostgreSQL array from binary format.
fn decode_pg_array(data: &[u8], array_type_oid: u32) -> Result<Value> {
    if data.len() < 12 {
        return Err(anyhow!("Array header too short"));
    }

    let mut buf = Bytes::copy_from_slice(data);

    let ndim = buf.get_i32();
    let _has_nulls = buf.get_i32(); // Null bitmap flag
    let element_oid = buf.get_u32();

    if ndim == 0 {
        return Ok(Value::Array(vec![]));
    }

    if ndim != 1 {
        // Multi-dimensional arrays - store as bytes (works perfectly for PG-to-PG)
        tracing::trace!(ndim, "Multi-dimensional array, storing as raw bytes");
        return Ok(Value::Bytes(data.to_vec()));
    }

    // Read dimension info
    let nelems = buf.get_i32() as usize;
    let _lower_bound = buf.get_i32(); // Array lower bound (usually 1)

    let mut elements = Vec::with_capacity(nelems);

    for _ in 0..nelems {
        if buf.remaining() < 4 {
            return Err(anyhow!("Unexpected end of array data"));
        }

        let elem_len = buf.get_i32();
        if elem_len == -1 {
            elements.push(Value::Null);
        } else {
            let elem_len = elem_len as usize;
            if buf.remaining() < elem_len {
                return Err(anyhow!("Array element data truncated"));
            }
            let elem_data = buf.copy_to_bytes(elem_len);
            let actual_oid = oid::array_element_type(array_type_oid).unwrap_or(element_oid);
            let value = decode_pg_binary(&elem_data, actual_oid)?;
            elements.push(value);
        }
    }

    Ok(Value::Array(elements))
}

/// Encode a Value array into PostgreSQL binary array format.
fn encode_pg_array(elements: &[Value], array_type_oid: u32) -> Result<Option<Vec<u8>>> {
    let element_oid = oid::array_element_type(array_type_oid)
        .ok_or_else(|| anyhow!("Unknown array type OID: {}", array_type_oid))?;

    let mut buf = BytesMut::new();

    // Number of dimensions (1 for simple arrays)
    buf.put_i32(1);

    // Has nulls flag
    let has_nulls = elements.iter().any(|v| matches!(v, Value::Null));
    buf.put_i32(if has_nulls { 1 } else { 0 });

    // Element type OID
    buf.put_u32(element_oid);

    // Dimension info
    buf.put_i32(elements.len() as i32); // number of elements
    buf.put_i32(1); // lower bound (PostgreSQL arrays are 1-indexed by default)

    // Encode each element
    for elem in elements {
        match encode_pg_binary(elem, element_oid)? {
            None => {
                buf.put_i32(-1); // NULL indicator
            }
            Some(data) => {
                buf.put_i32(data.len() as i32);
                buf.extend_from_slice(&data);
            }
        }
    }

    Ok(Some(buf.to_vec()))
}

/// Parse a PostgreSQL text representation of a value into our Value enum.
/// Used when pgoutput sends values in text format.
pub fn parse_pg_text(text: &str, type_oid: u32) -> Result<Value> {
    match type_oid {
        oid::BOOL => {
            match text {
                "t" | "true" | "TRUE" | "T" | "1" => Ok(Value::Bool(true)),
                "f" | "false" | "FALSE" | "F" | "0" => Ok(Value::Bool(false)),
                _ => Err(anyhow!("Invalid boolean value: {}", text)),
            }
        }

        oid::INT2 => {
            let v: i16 = text.parse().context("Invalid INT2")?;
            Ok(Value::Int16(v))
        }

        oid::INT4 | oid::OID => {
            let v: i32 = text.parse().context("Invalid INT4")?;
            Ok(Value::Int32(v))
        }

        oid::INT8 => {
            let v: i64 = text.parse().context("Invalid INT8")?;
            Ok(Value::Int64(v))
        }

        oid::FLOAT4 => {
            let v: f32 = text.parse().context("Invalid FLOAT4")?;
            Ok(Value::Float32(v))
        }

        oid::FLOAT8 | oid::NUMERIC => {
            let v: f64 = text.parse().context("Invalid FLOAT8/NUMERIC")?;
            Ok(Value::Float64(v))
        }

        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::CHAR | oid::NAME => {
            Ok(Value::Text(text.to_string()))
        }

        oid::BYTEA => {
            // PostgreSQL hex format: \x followed by hex digits
            if let Some(hex_str) = text.strip_prefix("\\x") {
                let bytes = hex::decode(hex_str)
                    .context("Invalid hex in BYTEA")?;
                Ok(Value::Bytes(bytes))
            } else {
                // Escape format (legacy)
                Ok(Value::Bytes(unescape_bytea(text)?))
            }
        }

        oid::JSON | oid::JSONB => {
            Ok(Value::Json(text.to_string()))
        }

        oid::UUID => {
            let uuid = uuid::Uuid::parse_str(text)
                .context("Invalid UUID")?;
            Ok(Value::Uuid(uuid))
        }

        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            // Parse ISO 8601 or PostgreSQL timestamp format
            // This is simplified - a full implementation would use chrono
            let unix_micros = parse_pg_timestamp(text)?;
            Ok(Value::Timestamp(unix_micros))
        }

        oid::DATE => {
            // Parse YYYY-MM-DD format
            let unix_days = parse_pg_date(text)?;
            Ok(Value::Date(unix_days))
        }

        _ => {
            // Unknown type - store as text
            Ok(Value::Text(text.to_string()))
        }
    }
}

/// Unescape PostgreSQL bytea escape format.
fn unescape_bytea(text: &str) -> Result<Vec<u8>> {
    let mut result = Vec::new();
    let mut chars = text.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('\\') => result.push(b'\\'),
                Some(c1) if c1.is_ascii_digit() => {
                    // Octal escape \NNN
                    let c2 = chars.next().ok_or_else(|| anyhow!("Incomplete octal escape"))?;
                    let c3 = chars.next().ok_or_else(|| anyhow!("Incomplete octal escape"))?;
                    let octal = format!("{}{}{}", c1, c2, c3);
                    let byte = u8::from_str_radix(&octal, 8)
                        .context("Invalid octal escape in bytea")?;
                    result.push(byte);
                }
                _ => return Err(anyhow!("Invalid escape sequence in bytea")),
            }
        } else {
            result.push(c as u8);
        }
    }

    Ok(result)
}

/// Parse a PostgreSQL timestamp string to Unix microseconds.
/// Simplified parser - handles common formats.
fn parse_pg_timestamp(text: &str) -> Result<i64> {
    // Common format: "2024-01-15 10:30:45.123456" or with timezone
    // Remove timezone suffix if present
    let text = text.trim();
    let (date_time, _tz) = if let Some(idx) = text.rfind('+') {
        (&text[..idx], Some(&text[idx..]))
    } else if let Some(idx) = text.rfind('-') {
        // Check if this is date separator or timezone
        if idx > 10 {
            (&text[..idx], Some(&text[idx..]))
        } else {
            (text, None)
        }
    } else {
        (text, None)
    };

    // Parse date and time parts
    let parts: Vec<&str> = date_time.split(|c| c == ' ' || c == 'T').collect();
    if parts.len() != 2 {
        return Err(anyhow!("Invalid timestamp format: {}", text));
    }

    let date_parts: Vec<i32> = parts[0]
        .split('-')
        .map(|s| s.parse())
        .collect::<std::result::Result<_, _>>()
        .context("Invalid date in timestamp")?;

    if date_parts.len() != 3 {
        return Err(anyhow!("Invalid date format in timestamp"));
    }

    let time_str = parts[1];
    let (time_parts_str, micros_str) = if let Some(idx) = time_str.find('.') {
        (&time_str[..idx], Some(&time_str[idx + 1..]))
    } else {
        (time_str, None)
    };

    let time_parts: Vec<i32> = time_parts_str
        .split(':')
        .map(|s| s.parse())
        .collect::<std::result::Result<_, _>>()
        .context("Invalid time in timestamp")?;

    if time_parts.len() != 3 {
        return Err(anyhow!("Invalid time format in timestamp"));
    }

    let micros: i64 = if let Some(ms) = micros_str {
        // Pad or truncate to 6 digits
        let padded = format!("{:0<6}", &ms[..ms.len().min(6)]);
        padded.parse().unwrap_or(0)
    } else {
        0
    };

    // Calculate Unix timestamp
    // Simplified calculation (doesn't account for leap seconds, etc.)
    let year = date_parts[0] as i64;
    let month = date_parts[1] as i64;
    let day = date_parts[2] as i64;
    let hour = time_parts[0] as i64;
    let minute = time_parts[1] as i64;
    let second = time_parts[2] as i64;

    // Days from Unix epoch to year start (simplified)
    let days_to_year = (year - 1970) * 365 + (year - 1969) / 4 - (year - 1901) / 100 + (year - 1601) / 400;

    // Days in preceding months (non-leap year basis)
    let days_in_months: [i64; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let mut days_to_month = days_in_months[(month - 1) as usize];

    // Add leap day if applicable
    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    if is_leap && month > 2 {
        days_to_month += 1;
    }

    let total_days = days_to_year + days_to_month + (day - 1);
    let total_seconds = total_days * 86400 + hour * 3600 + minute * 60 + second;

    Ok(total_seconds * 1_000_000 + micros)
}

/// Parse a PostgreSQL date string to Unix days.
fn parse_pg_date(text: &str) -> Result<i32> {
    let parts: Vec<i32> = text
        .trim()
        .split('-')
        .map(|s| s.parse())
        .collect::<std::result::Result<_, _>>()
        .context("Invalid date format")?;

    if parts.len() != 3 {
        return Err(anyhow!("Invalid date format: {}", text));
    }

    let year = parts[0] as i64;
    let month = parts[1] as i64;
    let day = parts[2] as i64;

    // Days from Unix epoch (simplified)
    let days_to_year = (year - 1970) * 365 + (year - 1969) / 4 - (year - 1901) / 100 + (year - 1601) / 400;

    let days_in_months: [i64; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let mut days_to_month = days_in_months[(month - 1) as usize];

    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    if is_leap && month > 2 {
        days_to_month += 1;
    }

    let total_days = days_to_year + days_to_month + (day - 1);

    Ok(total_days as i32)
}

/// Quote a PostgreSQL identifier (table name, column name, etc.)
/// to prevent SQL injection and handle special characters.
pub fn quote_ident(name: &str) -> String {
    // If the name is a simple identifier, no quoting needed
    let needs_quotes = name.chars().any(|c| {
        !c.is_ascii_lowercase() && !c.is_ascii_digit() && c != '_'
    }) || is_pg_keyword(name) || name.starts_with(|c: char| c.is_ascii_digit());

    if needs_quotes {
        // Double any quotes in the name and wrap in quotes
        let escaped = name.replace('"', "\"\"");
        format!("\"{}\"", escaped)
    } else {
        name.to_string()
    }
}

/// Check if a string is a PostgreSQL reserved keyword.
fn is_pg_keyword(s: &str) -> bool {
    // Common PostgreSQL keywords (subset - full list would be larger)
    const KEYWORDS: &[&str] = &[
        "all", "analyse", "analyze", "and", "any", "array", "as", "asc",
        "asymmetric", "both", "case", "cast", "check", "collate", "column",
        "constraint", "create", "cross", "current_catalog", "current_date",
        "current_role", "current_schema", "current_time", "current_timestamp",
        "current_user", "default", "deferrable", "desc", "distinct", "do",
        "else", "end", "except", "false", "fetch", "for", "foreign", "from",
        "grant", "group", "having", "in", "initially", "inner", "intersect",
        "into", "is", "join", "lateral", "leading", "left", "like", "limit",
        "localtime", "localtimestamp", "natural", "not", "null", "offset",
        "on", "only", "or", "order", "outer", "overlaps", "placing", "primary",
        "references", "returning", "right", "select", "session_user", "similar",
        "some", "symmetric", "table", "then", "to", "trailing", "true", "union",
        "unique", "user", "using", "variadic", "verbose", "when", "where",
        "window", "with",
    ];
    KEYWORDS.contains(&s.to_lowercase().as_str())
}

// Add hex dependency usage
mod hex {
    pub fn decode(s: &str) -> Result<Vec<u8>, std::num::ParseIntError> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_bool() {
        assert_eq!(decode_pg_binary(&[1], oid::BOOL).unwrap(), Value::Bool(true));
        assert_eq!(decode_pg_binary(&[0], oid::BOOL).unwrap(), Value::Bool(false));
    }

    #[test]
    fn test_decode_integers() {
        assert_eq!(
            decode_pg_binary(&42i16.to_be_bytes(), oid::INT2).unwrap(),
            Value::Int16(42)
        );
        assert_eq!(
            decode_pg_binary(&12345i32.to_be_bytes(), oid::INT4).unwrap(),
            Value::Int32(12345)
        );
        assert_eq!(
            decode_pg_binary(&9876543210i64.to_be_bytes(), oid::INT8).unwrap(),
            Value::Int64(9876543210)
        );
    }

    #[test]
    fn test_decode_floats() {
        assert_eq!(
            decode_pg_binary(&3.14f32.to_be_bytes(), oid::FLOAT4).unwrap(),
            Value::Float32(3.14)
        );
        assert_eq!(
            decode_pg_binary(&2.71828f64.to_be_bytes(), oid::FLOAT8).unwrap(),
            Value::Float64(2.71828)
        );
    }

    #[test]
    fn test_decode_text() {
        assert_eq!(
            decode_pg_binary(b"hello", oid::TEXT).unwrap(),
            Value::Text("hello".to_string())
        );
    }

    #[test]
    fn test_decode_uuid() {
        let uuid = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(
            decode_pg_binary(uuid.as_bytes(), oid::UUID).unwrap(),
            Value::Uuid(uuid)
        );
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let values = vec![
            (Value::Bool(true), oid::BOOL),
            (Value::Int32(42), oid::INT4),
            (Value::Float64(3.14), oid::FLOAT8),
            (Value::Text("test".to_string()), oid::TEXT),
        ];

        for (value, type_oid) in values {
            let encoded = encode_pg_binary(&value, type_oid).unwrap().unwrap();
            let decoded = decode_pg_binary(&encoded, type_oid).unwrap();
            assert_eq!(value, decoded);
        }
    }

    #[test]
    fn test_quote_ident() {
        assert_eq!(quote_ident("users"), "users");
        assert_eq!(quote_ident("User"), "\"User\"");
        assert_eq!(quote_ident("table"), "\"table\"");
        assert_eq!(quote_ident("my-table"), "\"my-table\"");
        assert_eq!(quote_ident("with\"quote"), "\"with\"\"quote\"");
    }

    #[test]
    fn test_parse_pg_date() {
        // 2024-01-15 should be some positive number of days from 1970-01-01
        let days = parse_pg_date("2024-01-15").unwrap();
        assert!(days > 19000); // Roughly 52 years worth of days
    }

    #[test]
    fn test_is_array() {
        assert!(oid::is_array(oid::INT4_ARRAY));
        assert!(oid::is_array(oid::TEXT_ARRAY));
        assert!(!oid::is_array(oid::INT4));
        assert!(!oid::is_array(oid::TEXT));
    }

    #[test]
    fn test_array_element_type() {
        assert_eq!(oid::array_element_type(oid::INT4_ARRAY), Some(oid::INT4));
        assert_eq!(oid::array_element_type(oid::TEXT_ARRAY), Some(oid::TEXT));
        assert_eq!(oid::array_element_type(oid::INT4), None);
    }
}
