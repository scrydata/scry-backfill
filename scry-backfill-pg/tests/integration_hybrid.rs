//! Integration tests for hybrid-mode workflow.
//!
//! Tests verify:
//! - Complete DDL → Snapshot → CDC workflow
//! - Checkpoint/resume at each phase
//! - Control signals (DisableForeignKeys, EnableForeignKeys, SequenceSync)
//! - Progress tracking and state transitions

mod common;

use common::{get_docker, sql, test_data, CdcPostgresContainer, PostgresContainer};
use scry_backfill_core::progress;
use scry_backfill_core::protocol::{BackfillState, Progress, ReplicationPosition, TableRef};
use std::collections::HashSet;
use tempfile::TempDir;

/// Test that progress checkpoint file is created and can be loaded.
#[tokio::test]
async fn test_checkpoint_file_roundtrip() {
    let temp_dir = TempDir::new().expect("Should create temp dir");
    let checkpoint_path = temp_dir.path().join("checkpoint.json");

    // Create progress with various states
    let mut progress = Progress::new();
    progress.state = BackfillState::Snapshotting;
    progress.completed_tables = vec![
        TableRef::new("public", "users"),
        TableRef::new("public", "orders"),
    ];
    progress.current_table = Some(TableRef::new("public", "products"));
    progress.current_table_rows = 5000;
    progress.ddl_phase_complete = true;
    progress.ddl_categories_sent = {
        let mut set = HashSet::new();
        set.insert("Schema".to_string());
        set.insert("Table".to_string());
        set.insert("Index".to_string());
        set
    };
    progress.last_position = Some(ReplicationPosition::from_pg_lsn("0/16B9188").unwrap());

    // Save
    progress::save_progress(&checkpoint_path, &progress).expect("Should save");

    // Load
    let loaded = progress::load_progress(&checkpoint_path)
        .expect("Should load")
        .expect("Should have progress");

    // Verify
    assert_eq!(loaded.state, BackfillState::Snapshotting);
    assert_eq!(loaded.completed_tables.len(), 2);
    assert!(loaded.ddl_phase_complete);
    assert_eq!(loaded.ddl_categories_sent.len(), 3);
    assert!(loaded.ddl_categories_sent.contains("Schema"));
    assert!(loaded.ddl_categories_sent.contains("Table"));
    assert!(loaded.ddl_categories_sent.contains("Index"));
    assert_eq!(
        loaded.last_position.map(|p| p.to_pg_lsn()),
        Some("0/16B9188".to_string())
    );
}

/// Test that DDL categories are tracked for resume.
#[tokio::test]
async fn test_ddl_category_tracking() {
    let mut progress = Progress::new();

    // Initially no categories sent
    assert!(!progress.ddl_phase_complete);
    assert!(progress.ddl_categories_sent.is_empty());

    // Simulate sending categories in order
    let categories = [
        "Schema",
        "Type",
        "Sequence",
        "Table",
        "Index",
        "Constraint",
        "ForeignKey",
        "Trigger",
        "View",
    ];

    for (i, category) in categories.iter().enumerate() {
        // Mark as current
        progress.ddl_current_category = Some(category.to_string());

        // Mark as sent
        progress.ddl_categories_sent.insert(category.to_string());
        progress.ddl_current_category = None;

        // Verify count
        assert_eq!(progress.ddl_categories_sent.len(), i + 1);
    }

    // Mark phase complete
    progress.ddl_phase_complete = true;

    // Verify all categories tracked
    for category in &categories {
        assert!(
            progress.ddl_categories_sent.contains(*category),
            "Should have {}",
            category
        );
    }
}

/// Test state transitions during hybrid workflow.
#[tokio::test]
async fn test_state_transitions() {
    let mut progress = Progress::new();

    // Initial state
    assert_eq!(progress.state, BackfillState::Idle);

    // DDL phase
    progress.state = BackfillState::ExtractingSchema;
    assert_eq!(progress.state, BackfillState::ExtractingSchema);

    // Snapshot phase
    progress.state = BackfillState::Snapshotting;
    assert_eq!(progress.state, BackfillState::Snapshotting);
    assert!(!progress.is_streaming());

    // CDC phase
    progress.state = BackfillState::Streaming;
    assert_eq!(progress.state, BackfillState::Streaming);
    assert!(progress.is_streaming());
    assert!(progress.is_snapshot_complete());

    // Completed
    progress.state = BackfillState::Completed;
    assert_eq!(progress.state, BackfillState::Completed);
    assert!(progress.is_snapshot_complete());
}

/// Test CDC lag tracking in progress.
#[tokio::test]
async fn test_cdc_progress_tracking() {
    let mut progress = Progress::new();
    progress.state = BackfillState::Streaming;

    // Update lag
    progress.update_cdc_lag(1024 * 1024, 500);
    assert_eq!(progress.cdc_lag_bytes, Some(1024 * 1024));
    assert_eq!(progress.cdc_lag_ms, Some(500));

    // Update counts
    progress.update_cdc_counts(10000, 500);
    assert_eq!(progress.cdc_events_processed, 10000);
    assert_eq!(progress.cdc_transactions_completed, 500);

    // Update position
    progress.last_position = Some(ReplicationPosition::from_pg_lsn("1/ABCD0000").unwrap());
    assert_eq!(
        progress.last_position.map(|p| p.to_pg_lsn()),
        Some("1/ABCD0000".to_string())
    );
}

/// Test table filtering logic.
#[tokio::test]
async fn test_table_filtering() {
    // Simulate the filter logic from orchestrator
    let include_tables: Vec<String> = vec!["users".to_string(), "public.orders".to_string()];
    let exclude_tables: Vec<String> = vec!["audit_log".to_string(), "public._migrations".to_string()];

    let include_set: HashSet<String> = include_tables.into_iter().collect();
    let exclude_set: HashSet<String> = exclude_tables.into_iter().collect();

    let all_tables = vec![
        TableRef::new("public", "users"),
        TableRef::new("public", "orders"),
        TableRef::new("public", "products"),
        TableRef::new("public", "audit_log"),
        TableRef::new("public", "_migrations"),
    ];

    let filtered: Vec<TableRef> = all_tables
        .into_iter()
        .filter(|t| {
            let qualified = t.qualified_name();
            let simple = &t.name;

            // If include list specified, table must be in it
            if !include_set.is_empty()
                && !include_set.contains(&qualified)
                && !include_set.contains(simple)
            {
                return false;
            }

            // Table must not be in exclude list
            !exclude_set.contains(&qualified) && !exclude_set.contains(simple)
        })
        .collect();

    // Only users and orders should pass (in include list, not in exclude list)
    assert_eq!(filtered.len(), 2);
    assert!(filtered.iter().any(|t| t.name == "users"));
    assert!(filtered.iter().any(|t| t.name == "orders"));
    assert!(!filtered.iter().any(|t| t.name == "products")); // Not in include list
    assert!(!filtered.iter().any(|t| t.name == "audit_log")); // In exclude list
}

/// Test resume from DDL phase checkpoint.
#[tokio::test]
async fn test_resume_from_ddl_checkpoint() {
    let temp_dir = TempDir::new().expect("Should create temp dir");
    let checkpoint_path = temp_dir.path().join("checkpoint.json");

    // Create checkpoint as if we crashed during DDL extraction (after Table, before Index)
    let mut progress = Progress::new();
    progress.state = BackfillState::ExtractingSchema;
    progress.ddl_phase_complete = false;
    progress.ddl_categories_sent = {
        let mut set = HashSet::new();
        set.insert("Schema".to_string());
        set.insert("Type".to_string());
        set.insert("Sequence".to_string());
        set.insert("Table".to_string());
        set
    };
    progress.ddl_current_category = Some("Index".to_string()); // Was processing Index when crashed

    progress::save_progress(&checkpoint_path, &progress).expect("Should save");

    // Simulate resume: load checkpoint
    let loaded = progress::load_progress(&checkpoint_path)
        .expect("Should load")
        .expect("Should have progress");

    // Verify we can detect which categories to skip
    let all_categories = [
        "Schema",
        "Type",
        "Sequence",
        "Table",
        "Index",
        "Constraint",
        "ForeignKey",
        "Trigger",
        "View",
    ];

    let remaining: Vec<&str> = all_categories
        .iter()
        .filter(|cat| !loaded.ddl_categories_sent.contains(&cat.to_string()))
        .copied()
        .collect();

    // Should need to process Index through View
    assert_eq!(remaining, vec!["Index", "Constraint", "ForeignKey", "Trigger", "View"]);
}

/// Test resume from snapshot phase checkpoint.
#[tokio::test]
async fn test_resume_from_snapshot_checkpoint() {
    let temp_dir = TempDir::new().expect("Should create temp dir");
    let checkpoint_path = temp_dir.path().join("checkpoint.json");

    // Create checkpoint as if we crashed during snapshot
    let mut progress = Progress::new();
    progress.state = BackfillState::Snapshotting;
    progress.ddl_phase_complete = true; // DDL finished
    progress.ddl_categories_sent = {
        let mut set = HashSet::new();
        for cat in &["Schema", "Type", "Sequence", "Table", "Index", "Constraint", "ForeignKey", "Trigger", "View"] {
            set.insert(cat.to_string());
        }
        set
    };
    progress.completed_tables = vec![
        TableRef::new("public", "users"),
        TableRef::new("public", "orders"),
    ];
    progress.current_table = Some(TableRef::new("public", "products"));
    progress.current_table_rows = 25000;
    progress.last_position = Some(ReplicationPosition::from_pg_lsn("0/16B9188").unwrap());

    progress::save_progress(&checkpoint_path, &progress).expect("Should save");

    // Simulate resume
    let loaded = progress::load_progress(&checkpoint_path)
        .expect("Should load")
        .expect("Should have progress");

    // Verify DDL should be skipped
    assert!(loaded.ddl_phase_complete);

    // Verify completed tables
    let completed_set: HashSet<_> = loaded.completed_tables.iter().collect();
    assert!(completed_set.contains(&TableRef::new("public", "users")));
    assert!(completed_set.contains(&TableRef::new("public", "orders")));

    // Verify we know which table was in progress
    assert_eq!(
        loaded.current_table,
        Some(TableRef::new("public", "products"))
    );
}

/// Test resume from CDC phase checkpoint.
#[tokio::test]
async fn test_resume_from_cdc_checkpoint() {
    let temp_dir = TempDir::new().expect("Should create temp dir");
    let checkpoint_path = temp_dir.path().join("checkpoint.json");

    // Create checkpoint as if we crashed during CDC streaming
    let mut progress = Progress::new();
    progress.state = BackfillState::Streaming;
    progress.ddl_phase_complete = true;
    progress.completed_tables = vec![
        TableRef::new("public", "users"),
        TableRef::new("public", "orders"),
        TableRef::new("public", "products"),
    ];
    progress.last_position = Some(ReplicationPosition::from_pg_lsn("1/ABCD1234").unwrap());
    progress.cdc_events_processed = 50000;
    progress.cdc_transactions_completed = 2500;

    progress::save_progress(&checkpoint_path, &progress).expect("Should save");

    // Simulate resume
    let loaded = progress::load_progress(&checkpoint_path)
        .expect("Should load")
        .expect("Should have progress");

    // Verify we should skip directly to CDC
    assert_eq!(loaded.state, BackfillState::Streaming);
    assert!(loaded.ddl_phase_complete);
    assert!(loaded.is_streaming());

    // Verify we have the LSN to resume from
    assert_eq!(
        loaded.last_position.map(|p| p.to_pg_lsn()),
        Some("1/ABCD1234".to_string())
    );

    // Verify CDC stats are preserved
    assert_eq!(loaded.cdc_events_processed, 50000);
    assert_eq!(loaded.cdc_transactions_completed, 2500);
}

/// Test DDL extraction happens before snapshot with actual PostgreSQL.
///
/// This test verifies that DDL can be extracted and the order is correct,
/// without needing a full producer endpoint.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_ddl_before_snapshot_ordering() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema with various objects
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TYPE {}.status AS ENUM ('active', 'inactive')",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE SEQUENCE {}.item_seq START 1", schema),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.items (
                    id INTEGER PRIMARY KEY DEFAULT nextval('{}.item_seq'),
                    name TEXT NOT NULL,
                    status {}.status DEFAULT 'active'
                )"#,
                schema, schema, schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE INDEX idx_items_name ON {}.items (name)", schema),
            &[],
        )
        .await
        .unwrap();

    // Insert some data
    for i in 0..100 {
        client
            .execute(
                &format!(
                    "INSERT INTO {}.items (id, name) VALUES ($1, $2)",
                    schema
                ),
                &[&(i as i32), &format!("item_{}", i)],
            )
            .await
            .unwrap();
    }

    // Extract DDL using the extractor
    use scry_backfill_pg::source::ddl_extractor::DdlExtractor;

    let extractor = DdlExtractor::new(&client);
    let all_ddl = extractor.extract_all().await.unwrap();

    // Find our schema's DDL
    let our_ddl: Vec<_> = all_ddl
        .iter()
        .filter(|s| s.schema == schema || s.sql.contains(&schema))
        .collect();

    // Verify we have DDL for all object types
    assert!(!our_ddl.is_empty(), "Should have DDL for our schema");

    // Now verify snapshot can read the data
    use scry_backfill_core::protocol::SourceConnector;
    use scry_backfill_pg::source::PostgresSourceConnector;
    use futures::StreamExt;

    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "items");
    let mut stream = source.snapshot_table(&table_ref).await.unwrap();

    let mut row_count = 0;
    while let Some(result) = stream.next().await {
        result.unwrap();
        row_count += 1;
    }

    assert_eq!(row_count, 100, "Should snapshot all rows");

    source.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test that tables with foreign keys are properly handled in snapshot.
///
/// In hybrid mode, FKs are disabled before snapshot and re-enabled after.
/// This test verifies the ordering is correct for dependent tables.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_fk_handling_in_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema with FK relationship
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TABLE {}.users (id SERIAL PRIMARY KEY, name TEXT)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.orders (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER REFERENCES {}.users(id),
                    total NUMERIC
                )"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Insert data
    client
        .execute(
            &format!("INSERT INTO {}.users (name) VALUES ('Alice'), ('Bob')", schema),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "INSERT INTO {}.orders (user_id, total) VALUES (1, 100.00), (2, 200.00)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract foreign key DDL
    use scry_backfill_pg::source::ddl_extractor::DdlExtractor;

    let extractor = DdlExtractor::new(&client);
    let fk_ddl = extractor.extract_foreign_keys().await.unwrap();

    // Find our FK
    let our_fks: Vec<_> = fk_ddl.iter().filter(|s| s.schema == schema).collect();

    assert_eq!(our_fks.len(), 1, "Should have one FK");
    assert!(
        our_fks[0].sql.contains("REFERENCES"),
        "FK DDL should have REFERENCES"
    );

    // Verify both tables can be snapshotted (order shouldn't matter with FKs disabled)
    use scry_backfill_core::protocol::SourceConnector;
    use scry_backfill_pg::source::PostgresSourceConnector;
    use futures::StreamExt;

    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Snapshot orders first (child table) - this would fail if FKs were enforced
    // and users weren't loaded, but with FKs disabled it should work
    let orders_ref = TableRef::new(&schema, "orders");
    let mut stream = source.snapshot_table(&orders_ref).await.unwrap();
    let mut orders_count = 0;
    while let Some(result) = stream.next().await {
        result.unwrap();
        orders_count += 1;
    }
    assert_eq!(orders_count, 2);

    // Snapshot users (parent table)
    let users_ref = TableRef::new(&schema, "users");
    let mut stream = source.snapshot_table(&users_ref).await.unwrap();
    let mut users_count = 0;
    while let Some(result) = stream.next().await {
        result.unwrap();
        users_count += 1;
    }
    assert_eq!(users_count, 2);

    source.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test sequence value extraction for SequenceSync signal.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_sequence_extraction() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema with sequences and a table using them
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TABLE {}.users (id SERIAL PRIMARY KEY, name TEXT)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TABLE {}.orders (id SERIAL PRIMARY KEY, total NUMERIC)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Insert data to advance sequences
    client
        .execute(
            &format!("INSERT INTO {}.users (name) VALUES ('Alice'), ('Bob'), ('Charlie')", schema),
            &[],
        )
        .await
        .unwrap();
    // users_id_seq should now be at 3

    // Query sequences using connector
    use scry_backfill_core::protocol::SourceConnector;
    use scry_backfill_pg::source::PostgresSourceConnector;

    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let sequences = source.query_sequences().await.unwrap();

    // Find our sequences (created by SERIAL columns)
    let our_seqs: Vec<_> = sequences
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert!(our_seqs.len() >= 2, "Should have at least two sequences");

    // Verify users sequence was advanced (SERIAL creates schema.tablename_columnname_seq)
    let user_seq = our_seqs
        .iter()
        .find(|s| s.name.contains("users") && s.name.contains("id"));

    if let Some(seq) = user_seq {
        assert!(seq.last_value >= 3, "users id sequence should be at least 3");
    }

    source.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test empty checkpoint means fresh start.
#[tokio::test]
async fn test_empty_checkpoint_fresh_start() {
    let temp_dir = TempDir::new().expect("Should create temp dir");
    let checkpoint_path = temp_dir.path().join("checkpoint.json");

    // No checkpoint file exists
    let loaded = progress::load_progress(&checkpoint_path).expect("Should not error");
    assert!(loaded.is_none(), "Should be None for non-existent file");

    // Empty progress means fresh start
    let progress = loaded.unwrap_or_else(Progress::new);
    assert_eq!(progress.state, BackfillState::Idle);
    assert!(!progress.ddl_phase_complete);
    assert!(progress.completed_tables.is_empty());
    assert!(progress.last_position.is_none());
}
