//! Verification system for row checksums, sequence validation, and schema drift detection.

use crate::metadata_store::MetadataStore;
use crate::metrics::ReceiverMetrics;
use dashmap::DashMap;
use scry_protocol::database_event::{DatabaseEventBatch, RelationMeta, Row};

#[cfg(test)]
use scry_protocol::database_event::ColumnMeta;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::{debug, warn};
use xxhash_rust::xxh64::xxh64;

/// Verifier for sequence validation, checksums, and schema drift detection.
pub struct Verifier {
    /// Last seen batch_seq per source_id.
    sequence_tracker: DashMap<String, u64>,

    /// Known schemas per (source_id, schema, table).
    schema_tracker: DashMap<(String, String, String), SchemaFingerprint>,

    /// Metadata store for persisting warnings.
    metadata_store: Arc<MetadataStore>,

    /// Metrics collector.
    metrics: Arc<ReceiverMetrics>,

    /// Whether to enable checksum computation.
    enable_checksums: bool,

    /// Whether to enable sequence validation.
    enable_sequence_validation: bool,

    /// Whether to enable schema drift detection.
    enable_schema_detection: bool,
}

/// Fingerprint of a table schema for drift detection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaFingerprint {
    /// Column definitions: (name, type_oid, type_modifier).
    pub columns: Vec<(String, u32, i32)>,

    /// First batch sequence where this schema was seen.
    pub first_seen_batch_seq: u64,
}

impl SchemaFingerprint {
    /// Create a fingerprint from relation metadata.
    pub fn from_relation_meta(meta: &RelationMeta, batch_seq: u64) -> Self {
        Self {
            columns: meta
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.type_oid, c.type_modifier))
                .collect(),
            first_seen_batch_seq: batch_seq,
        }
    }

    /// Get column names.
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|(name, _, _)| name.as_str()).collect()
    }

    /// Serialize to JSON for storage.
    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.columns).unwrap_or_default()
    }
}

/// Types of verification warnings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum VerificationWarning {
    /// Gap detected in batch sequence.
    SequenceGap {
        source_id: String,
        expected: u64,
        actual: u64,
        gap_size: u64,
    },

    /// Duplicate batch sequence received.
    DuplicateBatch {
        source_id: String,
        batch_seq: u64,
    },

    /// Schema change detected for a table.
    SchemaDrift {
        source_id: String,
        schema: String,
        table: String,
        old_columns: Vec<String>,
        new_columns: Vec<String>,
        added: Vec<String>,
        removed: Vec<String>,
    },

    /// Row checksum mismatch.
    ChecksumMismatch {
        event_id: Option<String>,
        expected: u64,
        actual: u64,
    },
}

impl VerificationWarning {
    /// Get the warning type as a string.
    pub fn warning_type(&self) -> &'static str {
        match self {
            VerificationWarning::SequenceGap { .. } => "sequence_gap",
            VerificationWarning::DuplicateBatch { .. } => "duplicate_batch",
            VerificationWarning::SchemaDrift { .. } => "schema_drift",
            VerificationWarning::ChecksumMismatch { .. } => "checksum_mismatch",
        }
    }

    /// Get the source_id if available.
    pub fn source_id(&self) -> Option<&str> {
        match self {
            VerificationWarning::SequenceGap { source_id, .. } => Some(source_id),
            VerificationWarning::DuplicateBatch { source_id, .. } => Some(source_id),
            VerificationWarning::SchemaDrift { source_id, .. } => Some(source_id),
            VerificationWarning::ChecksumMismatch { .. } => None,
        }
    }

    /// Serialize to JSON.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

impl Verifier {
    /// Create a new verifier.
    pub fn new(
        metadata_store: Arc<MetadataStore>,
        metrics: Arc<ReceiverMetrics>,
        enable_checksums: bool,
        enable_sequence_validation: bool,
        enable_schema_detection: bool,
    ) -> Self {
        Self {
            sequence_tracker: DashMap::new(),
            schema_tracker: DashMap::new(),
            metadata_store,
            metrics,
            enable_checksums,
            enable_sequence_validation,
            enable_schema_detection,
        }
    }

    /// Verify a batch, returning checksums and any warnings.
    pub fn verify_batch(
        &self,
        batch: &DatabaseEventBatch,
    ) -> (Vec<Option<u64>>, Vec<VerificationWarning>) {
        let mut warnings = Vec::new();
        let source_id = batch.source_id.as_deref().unwrap_or("unknown");

        // Sequence validation
        if self.enable_sequence_validation {
            if let Some(warning) = self.validate_sequence(source_id, batch.batch_seq) {
                warnings.push(warning);
            }
        }

        // Schema drift detection
        if self.enable_schema_detection {
            warnings.extend(self.detect_schema_drift(batch));
        }

        // Compute checksums
        let checksums = if self.enable_checksums {
            batch
                .events
                .iter()
                .map(|event| event.new_row.as_ref().map(compute_row_checksum))
                .collect()
        } else {
            vec![None; batch.events.len()]
        };

        // Record warnings in metadata store
        for warning in &warnings {
            self.record_warning(warning);
        }

        (checksums, warnings)
    }

    /// Validate batch sequence, returning a warning if there's an issue.
    fn validate_sequence(&self, source_id: &str, batch_seq: u64) -> Option<VerificationWarning> {
        let expected = self
            .sequence_tracker
            .get(source_id)
            .map(|v| *v + 1)
            .unwrap_or(batch_seq); // First batch, accept any

        if batch_seq < expected {
            // Possible duplicate
            self.metrics.inc_sequence_duplicate();
            warn!(
                source_id = source_id,
                expected = expected,
                actual = batch_seq,
                "Possible duplicate batch detected"
            );
            return Some(VerificationWarning::DuplicateBatch {
                source_id: source_id.to_string(),
                batch_seq,
            });
        }

        if batch_seq > expected {
            // Gap detected
            let gap_size = batch_seq - expected;
            self.metrics.inc_sequence_gap();
            warn!(
                source_id = source_id,
                expected = expected,
                actual = batch_seq,
                gap = gap_size,
                "Sequence gap detected"
            );
            // Update tracker but still record the warning
            self.sequence_tracker.insert(source_id.to_string(), batch_seq);
            return Some(VerificationWarning::SequenceGap {
                source_id: source_id.to_string(),
                expected,
                actual: batch_seq,
                gap_size,
            });
        }

        // Normal case: expected == batch_seq
        self.sequence_tracker.insert(source_id.to_string(), batch_seq);
        None
    }

    /// Detect schema drift in the batch's relation metadata.
    fn detect_schema_drift(&self, batch: &DatabaseEventBatch) -> Vec<VerificationWarning> {
        let mut warnings = Vec::new();
        let source_id = batch.source_id.as_deref().unwrap_or("unknown");

        // Check relation metadata in batch
        for relation in &batch.relations {
            let key = (
                source_id.to_string(),
                relation.schema.clone(),
                relation.table.clone(),
            );

            let new_fingerprint = SchemaFingerprint::from_relation_meta(relation, batch.batch_seq);

            if let Some(existing) = self.schema_tracker.get(&key) {
                if existing.columns != new_fingerprint.columns {
                    // Schema drift detected
                    self.metrics.inc_schema_drift();

                    let old_names: std::collections::HashSet<_> = existing
                        .columns
                        .iter()
                        .map(|(n, _, _)| n.clone())
                        .collect();
                    let new_names: std::collections::HashSet<_> = new_fingerprint
                        .columns
                        .iter()
                        .map(|(n, _, _)| n.clone())
                        .collect();

                    let added: Vec<String> = new_names.difference(&old_names).cloned().collect();
                    let removed: Vec<String> = old_names.difference(&new_names).cloned().collect();

                    warn!(
                        source_id = source_id,
                        schema = %relation.schema,
                        table = %relation.table,
                        added = ?added,
                        removed = ?removed,
                        "Schema drift detected"
                    );

                    warnings.push(VerificationWarning::SchemaDrift {
                        source_id: source_id.to_string(),
                        schema: relation.schema.clone(),
                        table: relation.table.clone(),
                        old_columns: existing.column_names().iter().map(|s| s.to_string()).collect(),
                        new_columns: new_fingerprint.column_names().iter().map(|s| s.to_string()).collect(),
                        added,
                        removed,
                    });

                    // Record the new schema version
                    let _ = self.metadata_store.record_schema_version(
                        source_id,
                        &relation.schema,
                        &relation.table,
                        &new_fingerprint.to_json(),
                        batch.batch_seq,
                    );
                }
            } else {
                // First time seeing this table
                debug!(
                    source_id = source_id,
                    schema = %relation.schema,
                    table = %relation.table,
                    columns = ?new_fingerprint.column_names(),
                    "Recording initial schema"
                );

                let _ = self.metadata_store.record_schema_version(
                    source_id,
                    &relation.schema,
                    &relation.table,
                    &new_fingerprint.to_json(),
                    batch.batch_seq,
                );
            }

            self.schema_tracker.insert(key, new_fingerprint);
        }

        // Also check events for schema information
        for event in &batch.events {
            if let Some(ref relation) = event.relation_meta {
                let key = (
                    source_id.to_string(),
                    relation.schema.clone(),
                    relation.table.clone(),
                );

                if !self.schema_tracker.contains_key(&key) {
                    let fingerprint = SchemaFingerprint::from_relation_meta(relation, batch.batch_seq);
                    let _ = self.metadata_store.record_schema_version(
                        source_id,
                        &relation.schema,
                        &relation.table,
                        &fingerprint.to_json(),
                        batch.batch_seq,
                    );
                    self.schema_tracker.insert(key, fingerprint);
                }
            }
        }

        warnings
    }

    /// Record a warning to the metadata store.
    fn record_warning(&self, warning: &VerificationWarning) {
        self.metrics.inc_verification_warning();

        let source_id = warning.source_id().unwrap_or("unknown");
        let batch_seq = match warning {
            VerificationWarning::SequenceGap { actual, .. } => Some(*actual),
            VerificationWarning::DuplicateBatch { batch_seq, .. } => Some(*batch_seq),
            _ => None,
        };

        if let Err(e) = self.metadata_store.record_warning(
            source_id,
            warning.warning_type(),
            batch_seq,
            &warning.to_json(),
        ) {
            warn!(error = %e, "Failed to record warning to metadata store");
        }
    }

    /// Get the last known batch sequence for a source.
    pub fn get_last_batch_seq(&self, source_id: &str) -> Option<u64> {
        self.sequence_tracker.get(source_id).map(|v| *v)
    }

    /// Initialize sequence tracker from metadata store.
    pub fn initialize_from_store(&self) -> Result<(), crate::error::ReceiverError> {
        let states = self.metadata_store.get_all_sequence_states()?;
        for state in states {
            self.sequence_tracker.insert(state.source_id, state.last_batch_seq);
        }
        Ok(())
    }
}

/// Compute xxHash64 checksum for a row.
pub fn compute_row_checksum(row: &Row) -> u64 {
    let mut hasher_input = Vec::new();

    for value in &row.values {
        // Include type tag
        hasher_input.push(value.type_tag as u8);
        // Include type OID as bytes
        hasher_input.extend_from_slice(&value.type_oid.to_le_bytes());
        // Include data if present
        if let Some(ref data) = value.data {
            hasher_input.extend_from_slice(&(data.len() as u32).to_le_bytes());
            hasher_input.extend_from_slice(data);
        } else {
            hasher_input.extend_from_slice(&0u32.to_le_bytes());
        }
    }

    xxh64(&hasher_input, 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use scry_protocol::database_event::{ColumnValue, Row, TypeTag};

    fn create_test_verifier() -> Verifier {
        let metadata_store = Arc::new(MetadataStore::new_in_memory().expect("should create store"));
        let metrics = Arc::new(ReceiverMetrics::new());
        Verifier::new(metadata_store, metrics, true, true, true)
    }

    #[test]
    fn test_compute_row_checksum() {
        let row = Row::new(vec![
            ColumnValue::from_pg_binary(TypeTag::Int32, 23, vec![0, 0, 0, 42]),
            ColumnValue::from_pg_binary(TypeTag::Text, 25, b"hello".to_vec()),
        ]);

        let checksum = compute_row_checksum(&row);
        assert!(checksum != 0);

        // Same row should produce same checksum
        let checksum2 = compute_row_checksum(&row);
        assert_eq!(checksum, checksum2);

        // Different row should produce different checksum
        let row2 = Row::new(vec![
            ColumnValue::from_pg_binary(TypeTag::Int32, 23, vec![0, 0, 0, 43]),
            ColumnValue::from_pg_binary(TypeTag::Text, 25, b"hello".to_vec()),
        ]);
        let checksum3 = compute_row_checksum(&row2);
        assert_ne!(checksum, checksum3);
    }

    #[test]
    fn test_sequence_validation_normal() {
        let verifier = create_test_verifier();

        // First batch
        let warning = verifier.validate_sequence("source1", 1);
        assert!(warning.is_none());

        // Sequential batch
        let warning = verifier.validate_sequence("source1", 2);
        assert!(warning.is_none());
    }

    #[test]
    fn test_sequence_validation_gap() {
        let verifier = create_test_verifier();

        verifier.validate_sequence("source1", 1);

        // Gap: expected 2, got 5
        let warning = verifier.validate_sequence("source1", 5);
        assert!(warning.is_some());

        match warning {
            Some(VerificationWarning::SequenceGap {
                expected,
                actual,
                gap_size,
                ..
            }) => {
                assert_eq!(expected, 2);
                assert_eq!(actual, 5);
                assert_eq!(gap_size, 3);
            }
            _ => panic!("Expected SequenceGap warning"),
        }
    }

    #[test]
    fn test_sequence_validation_duplicate() {
        let verifier = create_test_verifier();

        verifier.validate_sequence("source1", 5);

        // Duplicate: expected 6, got 3
        let warning = verifier.validate_sequence("source1", 3);
        assert!(warning.is_some());

        match warning {
            Some(VerificationWarning::DuplicateBatch { batch_seq, .. }) => {
                assert_eq!(batch_seq, 3);
            }
            _ => panic!("Expected DuplicateBatch warning"),
        }
    }

    #[test]
    fn test_schema_fingerprint() {
        let meta = RelationMeta {
            rel_id: 12345,
            schema: "public".to_string(),
            table: "users".to_string(),
            columns: vec![
                ColumnMeta {
                    name: "id".to_string(),
                    type_oid: 23,
                    type_modifier: -1,
                    is_key: true,
                },
                ColumnMeta {
                    name: "name".to_string(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
            ],
            replica_identity: Default::default(),
        };

        let fingerprint = SchemaFingerprint::from_relation_meta(&meta, 1);
        assert_eq!(fingerprint.columns.len(), 2);
        assert_eq!(fingerprint.column_names(), vec!["id", "name"]);

        let json = fingerprint.to_json();
        assert!(json.contains("id"));
        assert!(json.contains("name"));
    }

    #[test]
    fn test_verification_warning_json() {
        let warning = VerificationWarning::SequenceGap {
            source_id: "test".to_string(),
            expected: 5,
            actual: 10,
            gap_size: 5,
        };

        let json = warning.to_json();
        assert!(json.contains("sequence_gap"));
        assert!(json.contains("\"expected\":5"));
        assert!(json.contains("\"actual\":10"));
    }
}
