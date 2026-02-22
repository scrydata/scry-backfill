//! Dynamic test data generation for benchmarks.
//!
//! Provides utilities for generating realistic `DatabaseEvent` instances
//! with proper PostgreSQL binary format data for benchmarking.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use scry_protocol::database_event::{
    ColumnMeta, ColumnValue, DatabaseEvent, DatabaseEventBatch, DatabaseEventBuilder,
    RelationMeta, ReplicaIdentity, Row, TypeTag, serialize_batch,
};

/// Configuration for generating test fixtures.
#[derive(Debug, Clone)]
pub struct FixtureConfig {
    /// Number of events per batch.
    pub batch_size: usize,
    /// Size of text columns in bytes.
    pub text_column_size: usize,
    /// Whether to include JSONB columns.
    pub include_json: bool,
    /// Whether to include arrays.
    pub include_arrays: bool,
    /// Seed for reproducible random generation.
    pub seed: u64,
}

impl Default for FixtureConfig {
    fn default() -> Self {
        Self {
            batch_size: 1000,
            text_column_size: 50,
            include_json: true,
            include_arrays: false,
            seed: 12345,
        }
    }
}

/// Pre-defined scale configurations.
pub mod scales {
    use super::FixtureConfig;

    /// Small scale: 100 events per batch.
    pub fn small() -> FixtureConfig {
        FixtureConfig {
            batch_size: 100,
            text_column_size: 30,
            include_json: false,
            include_arrays: false,
            seed: 12345,
        }
    }

    /// Medium scale: 10,000 events per batch.
    pub fn medium() -> FixtureConfig {
        FixtureConfig {
            batch_size: 10_000,
            text_column_size: 50,
            include_json: true,
            include_arrays: false,
            seed: 12345,
        }
    }

    /// Large scale: 100,000 events per batch.
    pub fn large() -> FixtureConfig {
        FixtureConfig {
            batch_size: 100_000,
            text_column_size: 100,
            include_json: true,
            include_arrays: false,
            seed: 12345,
        }
    }
}

/// PostgreSQL type OIDs for common types.
pub mod pg_oids {
    pub const INT4: u32 = 23;
    pub const INT8: u32 = 20;
    pub const TEXT: u32 = 25;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const UUID: u32 = 2950;
    pub const JSONB: u32 = 3802;
    pub const FLOAT8: u32 = 701;
    pub const BOOL: u32 = 16;
}

/// Benchmark fixture generator.
pub struct BenchFixtures;

impl BenchFixtures {
    /// Generate a single `DatabaseEvent` with realistic data.
    ///
    /// The event contains columns: id (INT4), name (TEXT), value (FLOAT8),
    /// created_at (TIMESTAMPTZ), and optionally metadata (JSONB).
    pub fn generate_event(config: &FixtureConfig, index: usize) -> DatabaseEvent {
        let mut rng = StdRng::seed_from_u64(config.seed.wrapping_add(index as u64));

        let columns = Self::column_names(config);
        let new_row = Self::generate_row(&mut rng, config, index);

        DatabaseEventBuilder::insert("public", "bench_data")
            .position(index as u64)
            .transaction_id((index / 100) as u64)
            .columns(columns)
            .new_row(new_row)
            .build()
    }

    /// Generate an UPDATE event with both old and new rows.
    pub fn generate_update_event(config: &FixtureConfig, index: usize) -> DatabaseEvent {
        let mut rng = StdRng::seed_from_u64(config.seed.wrapping_add(index as u64));

        let columns = Self::column_names(config);
        let old_row = Self::generate_row(&mut rng, config, index);

        // Generate a different new row
        let mut rng2 = StdRng::seed_from_u64(config.seed.wrapping_add(index as u64 + 1_000_000));
        let new_row = Self::generate_row(&mut rng2, config, index);

        DatabaseEventBuilder::update("public", "bench_data")
            .position(index as u64)
            .transaction_id((index / 100) as u64)
            .columns(columns)
            .old_row(old_row)
            .new_row(new_row)
            .build()
    }

    /// Generate a DELETE event with old row.
    pub fn generate_delete_event(config: &FixtureConfig, index: usize) -> DatabaseEvent {
        let mut rng = StdRng::seed_from_u64(config.seed.wrapping_add(index as u64));

        let columns = Self::column_names(config);
        let old_row = Self::generate_row(&mut rng, config, index);

        DatabaseEventBuilder::delete("public", "bench_data")
            .position(index as u64)
            .transaction_id((index / 100) as u64)
            .columns(columns)
            .old_row(old_row)
            .build()
    }

    /// Generate a batch of INSERT events.
    pub fn generate_batch(config: &FixtureConfig, batch_seq: u64) -> DatabaseEventBatch {
        let events: Vec<DatabaseEvent> = (0..config.batch_size)
            .map(|i| Self::generate_event(config, i + (batch_seq as usize * config.batch_size)))
            .collect();

        let relation_meta = Self::generate_relation_meta(config);

        DatabaseEventBatch {
            events,
            source_id: Some("bench-source".to_string()),
            batch_seq,
            relations: vec![relation_meta],
            control_directive: None,
            sequence_values: None,
            backfill_metadata: None,
        }
    }

    /// Generate a batch with mixed operation types.
    pub fn generate_mixed_batch(config: &FixtureConfig, batch_seq: u64) -> DatabaseEventBatch {
        let events: Vec<DatabaseEvent> = (0..config.batch_size)
            .map(|i| {
                let idx = i + (batch_seq as usize * config.batch_size);
                match i % 10 {
                    0..=6 => Self::generate_event(config, idx),      // 70% INSERT
                    7..=8 => Self::generate_update_event(config, idx), // 20% UPDATE
                    _ => Self::generate_delete_event(config, idx),    // 10% DELETE
                }
            })
            .collect();

        let relation_meta = Self::generate_relation_meta(config);

        DatabaseEventBatch {
            events,
            source_id: Some("bench-source".to_string()),
            batch_seq,
            relations: vec![relation_meta],
            control_directive: None,
            sequence_values: None,
            backfill_metadata: None,
        }
    }

    /// Generate pre-serialized FlexBuffer bytes for a batch.
    ///
    /// This is useful for benchmarks that want to measure deserialization
    /// without the overhead of batch generation.
    pub fn generate_serialized_batch(config: &FixtureConfig, batch_seq: u64) -> Vec<u8> {
        let batch = Self::generate_batch(config, batch_seq);
        serialize_batch(&batch).expect("serialization should not fail")
    }

    /// Generate pre-serialized mixed operation batch.
    pub fn generate_serialized_mixed_batch(config: &FixtureConfig, batch_seq: u64) -> Vec<u8> {
        let batch = Self::generate_mixed_batch(config, batch_seq);
        serialize_batch(&batch).expect("serialization should not fail")
    }

    /// Generate SQL for creating the benchmark table.
    pub fn generate_table_ddl(schema: &str, table: &str, config: &FixtureConfig) -> String {
        let mut ddl = format!(
            r#"CREATE TABLE IF NOT EXISTS {schema}.{table} (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    value DOUBLE PRECISION,
    created_at TIMESTAMPTZ DEFAULT NOW()"#
        );

        if config.include_json {
            ddl.push_str(",\n    metadata JSONB");
        }

        ddl.push_str("\n);");
        ddl
    }

    /// Generate SQL for bulk inserting test data using generate_series.
    ///
    /// Uses PostgreSQL's `generate_series()` for fast bulk inserts.
    pub fn generate_seed_sql(schema: &str, table: &str, count: usize, config: &FixtureConfig) -> String {
        let text_len = config.text_column_size;

        if config.include_json {
            format!(
                r#"INSERT INTO {schema}.{table} (id, name, value, created_at, metadata)
SELECT
    i,
    'name_' || i || '_' || repeat('x', {text_len}),
    random() * 1000000,
    NOW() - (random() * interval '365 days'),
    jsonb_build_object('key', i, 'data', repeat('y', 20))
FROM generate_series(1, {count}) AS i;"#
            )
        } else {
            format!(
                r#"INSERT INTO {schema}.{table} (id, name, value, created_at)
SELECT
    i,
    'name_' || i || '_' || repeat('x', {text_len}),
    random() * 1000000,
    NOW() - (random() * interval '365 days')
FROM generate_series(1, {count}) AS i;"#
            )
        }
    }

    /// Generate column names for the benchmark table.
    fn column_names(config: &FixtureConfig) -> Vec<String> {
        let mut cols = vec![
            "id".to_string(),
            "name".to_string(),
            "value".to_string(),
            "created_at".to_string(),
        ];
        if config.include_json {
            cols.push("metadata".to_string());
        }
        cols
    }

    /// Generate a row with realistic PostgreSQL binary data.
    fn generate_row(rng: &mut StdRng, config: &FixtureConfig, index: usize) -> Row {
        let mut values = vec![
            // id: INT4 (4 bytes, big-endian)
            ColumnValue::from_pg_binary(
                TypeTag::Int32,
                pg_oids::INT4,
                (index as i32).to_be_bytes().to_vec(),
            ),
            // name: TEXT
            ColumnValue::from_pg_binary(
                TypeTag::Text,
                pg_oids::TEXT,
                Self::generate_text(rng, config.text_column_size),
            ),
            // value: FLOAT8 (8 bytes, big-endian)
            ColumnValue::from_pg_binary(
                TypeTag::Float64,
                pg_oids::FLOAT8,
                rng.gen::<f64>().to_be_bytes().to_vec(),
            ),
            // created_at: TIMESTAMPTZ (8 bytes, microseconds since 2000-01-01)
            ColumnValue::from_pg_binary(
                TypeTag::TimestampTz,
                pg_oids::TIMESTAMPTZ,
                Self::generate_timestamp(rng),
            ),
        ];

        if config.include_json {
            // metadata: JSONB
            values.push(ColumnValue::from_pg_binary(
                TypeTag::Jsonb,
                pg_oids::JSONB,
                Self::generate_jsonb(rng, index),
            ));
        }

        Row::new(values)
    }

    /// Generate relation metadata for the benchmark table.
    fn generate_relation_meta(config: &FixtureConfig) -> RelationMeta {
        let mut columns = vec![
            ColumnMeta {
                name: "id".to_string(),
                type_oid: pg_oids::INT4,
                type_modifier: -1,
                is_key: true,
            },
            ColumnMeta {
                name: "name".to_string(),
                type_oid: pg_oids::TEXT,
                type_modifier: -1,
                is_key: false,
            },
            ColumnMeta {
                name: "value".to_string(),
                type_oid: pg_oids::FLOAT8,
                type_modifier: -1,
                is_key: false,
            },
            ColumnMeta {
                name: "created_at".to_string(),
                type_oid: pg_oids::TIMESTAMPTZ,
                type_modifier: -1,
                is_key: false,
            },
        ];

        if config.include_json {
            columns.push(ColumnMeta {
                name: "metadata".to_string(),
                type_oid: pg_oids::JSONB,
                type_modifier: -1,
                is_key: false,
            });
        }

        RelationMeta {
            rel_id: 16384,
            schema: "public".to_string(),
            table: "bench_data".to_string(),
            columns,
            replica_identity: ReplicaIdentity::Default,
        }
    }

    /// Generate random text of specified length.
    fn generate_text(rng: &mut StdRng, len: usize) -> Vec<u8> {
        const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_";
        (0..len)
            .map(|_| CHARS[rng.gen_range(0..CHARS.len())])
            .collect()
    }

    /// Generate a PostgreSQL TIMESTAMPTZ binary value.
    ///
    /// PostgreSQL stores TIMESTAMPTZ as microseconds since 2000-01-01 00:00:00 UTC.
    fn generate_timestamp(rng: &mut StdRng) -> Vec<u8> {
        // Random timestamp in the past year (in microseconds)
        // PostgreSQL epoch is 2000-01-01, we'll generate times around 2024
        let base_us: i64 = 756_864_000_000_000; // ~2024-01-01 in PG epoch
        let offset_us: i64 = rng.gen_range(0..31_536_000_000_000); // Up to 1 year
        (base_us + offset_us).to_be_bytes().to_vec()
    }

    /// Generate a PostgreSQL JSONB binary value.
    ///
    /// JSONB binary format starts with version byte (1), then the JSON text.
    fn generate_jsonb(rng: &mut StdRng, index: usize) -> Vec<u8> {
        let json = format!(
            r#"{{"id":{},"rand":{},"data":"{}"}}"#,
            index,
            rng.gen::<u32>(),
            Self::generate_text_string(rng, 20)
        );
        let mut bytes = vec![1u8]; // JSONB version byte
        bytes.extend(json.as_bytes());
        bytes
    }

    /// Generate random text as a String.
    fn generate_text_string(rng: &mut StdRng, len: usize) -> String {
        String::from_utf8(Self::generate_text(rng, len)).expect("generated text is valid UTF-8")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scry_protocol::database_event::{read_batch, OperationType};

    #[test]
    fn test_generate_event() {
        let config = scales::small();
        let event = BenchFixtures::generate_event(&config, 0);

        assert_eq!(event.operation, OperationType::Insert);
        assert_eq!(event.schema, "public");
        assert_eq!(event.table, "bench_data");
        assert!(event.new_row.is_some());

        let row = event.new_row.as_ref().expect("new_row exists");
        assert_eq!(row.values.len(), 4); // No JSON in small config
    }

    #[test]
    fn test_generate_batch() {
        let config = FixtureConfig {
            batch_size: 10,
            ..scales::small()
        };
        let batch = BenchFixtures::generate_batch(&config, 0);

        assert_eq!(batch.events.len(), 10);
        assert_eq!(batch.batch_seq, 0);
        assert_eq!(batch.source_id, Some("bench-source".to_string()));
        assert_eq!(batch.relations.len(), 1);
    }

    #[test]
    fn test_serialization_roundtrip() {
        let config = FixtureConfig {
            batch_size: 100,
            ..scales::medium()
        };
        let serialized = BenchFixtures::generate_serialized_batch(&config, 42);

        assert!(!serialized.is_empty());

        let deserialized = read_batch(&serialized).expect("deserialization should succeed");
        assert_eq!(deserialized.events.len(), 100);
        assert_eq!(deserialized.batch_seq, 42);
    }

    #[test]
    fn test_mixed_batch_operations() {
        let config = FixtureConfig {
            batch_size: 100,
            ..scales::small()
        };
        let batch = BenchFixtures::generate_mixed_batch(&config, 0);

        let inserts = batch
            .events
            .iter()
            .filter(|e| e.operation == OperationType::Insert)
            .count();
        let updates = batch
            .events
            .iter()
            .filter(|e| e.operation == OperationType::Update)
            .count();
        let deletes = batch
            .events
            .iter()
            .filter(|e| e.operation == OperationType::Delete)
            .count();

        assert_eq!(inserts, 70); // 70%
        assert_eq!(updates, 20); // 20%
        assert_eq!(deletes, 10); // 10%
    }

    #[test]
    fn test_reproducibility() {
        let config = scales::small();

        let event1 = BenchFixtures::generate_event(&config, 42);
        let event2 = BenchFixtures::generate_event(&config, 42);

        // Same seed + index should produce identical events
        let row1 = event1.new_row.as_ref().expect("row1");
        let row2 = event2.new_row.as_ref().expect("row2");

        assert_eq!(row1.values.len(), row2.values.len());
        for (v1, v2) in row1.values.iter().zip(row2.values.iter()) {
            assert_eq!(v1.data, v2.data);
        }
    }

    #[test]
    fn test_generate_ddl() {
        let config = scales::medium();
        let ddl = BenchFixtures::generate_table_ddl("public", "test_table", &config);

        assert!(ddl.contains("CREATE TABLE"));
        assert!(ddl.contains("public.test_table"));
        assert!(ddl.contains("id INTEGER PRIMARY KEY"));
        assert!(ddl.contains("metadata JSONB")); // medium config includes JSON
    }

    #[test]
    fn test_generate_seed_sql() {
        let config = scales::medium();
        let sql = BenchFixtures::generate_seed_sql("public", "test_table", 1000, &config);

        assert!(sql.contains("INSERT INTO public.test_table"));
        assert!(sql.contains("generate_series(1, 1000)"));
        assert!(sql.contains("jsonb_build_object")); // medium config includes JSON
    }
}
