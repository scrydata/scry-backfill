//! Integration tests for PostgreSQL target writer.
//!
//! These tests verify:
//! - Table creation (ensure_table)
//! - Change event application (INSERT, UPDATE, DELETE)
//! - Transaction handling
//! - Progress saving and loading
//! - DDL generation

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use scry_backfill_core::protocol::{
    ChangeEvent, ChangeOperation, ColumnMetadata, Progress, ReplicationPosition, Row,
    TableMetadata, TableRef, TargetWriter, Value,
};
use scry_backfill_pg::target::PostgresTargetWriter;

/// Test ensure_table creates table with correct schema.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_ensure_table_creates_table() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata {
                name: "id".to_string(),
                position: 1,
                data_type: "integer".to_string(),
                nullable: false,
                is_primary_key: true,
                default_value: None,
            },
            ColumnMetadata {
                name: "name".to_string(),
                position: 2,
                data_type: "varchar(100)".to_string(),
                nullable: false,
                is_primary_key: false,
                default_value: None,
            },
            ColumnMetadata {
                name: "description".to_string(),
                position: 3,
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: Some("'default'".to_string()),
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    // Verify table exists
    let exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
            &[&schema, &table],
        )
        .await
        .unwrap()
        .get(0);
    assert!(exists);

    // Verify columns
    let cols = client
        .query(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
            &[&schema, &table],
        )
        .await
        .unwrap();

    assert_eq!(cols.len(), 3);
    assert_eq!(cols[0].get::<_, &str>(0), "id");
    assert_eq!(cols[1].get::<_, &str>(0), "name");
    assert_eq!(cols[2].get::<_, &str>(0), "description");

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test ensure_table is idempotent.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_ensure_table_idempotent() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata {
                name: "id".to_string(),
                position: 1,
                data_type: "integer".to_string(),
                nullable: false,
                is_primary_key: true,
                default_value: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    // Call ensure_table multiple times
    writer.ensure_table(&metadata).await.unwrap();
    writer.ensure_table(&metadata).await.unwrap();
    writer.ensure_table(&metadata).await.unwrap();

    // Should still have one table
    let count: i64 = client
        .query_one(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2",
            &[&schema, &table],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 1);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test apply_change for INSERT operations.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_apply_change_insert() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    // Ensure table to populate metadata cache
    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Apply INSERT
    let event = ChangeEvent {
        position: ReplicationPosition::MIN,
        transaction_id: Some(1),
        timestamp: None,
        operation: ChangeOperation::Insert,
        table: TableRef::new(&schema, &table),
        columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
        old_row: None,
        new_row: Some(Row::new(vec![
            Value::Int32(42),
            Value::Text("test_name".to_string()),
            Value::Float64(123.45),
        ])),
    };

    writer.apply_change(&event).await.unwrap();

    // Verify
    let row = client
        .query_one(&format!("SELECT id, name, value FROM {}.{} WHERE id = 42", schema, table), &[])
        .await
        .unwrap();

    assert_eq!(row.get::<_, i32>(0), 42);
    assert_eq!(row.get::<_, String>(1), "test_name");
    let val: f64 = row.get(2);
    assert!((val - 123.45).abs() < 0.001);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test apply_change for UPDATE operations.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_apply_change_update() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();
    sql::insert_simple_rows(&client, &schema, &table, 5).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Apply UPDATE for id=2
    let event = ChangeEvent {
        position: ReplicationPosition::MIN,
        transaction_id: Some(1),
        timestamp: None,
        operation: ChangeOperation::Update,
        table: TableRef::new(&schema, &table),
        columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
        old_row: Some(Row::new(vec![
            Value::Int32(2),
            Value::Text("name_2".to_string()),
            Value::Float64(3.0),
        ])),
        new_row: Some(Row::new(vec![
            Value::Int32(2),
            Value::Text("updated_name".to_string()),
            Value::Float64(999.99),
        ])),
    };

    writer.apply_change(&event).await.unwrap();

    // Verify
    let row = client
        .query_one(&format!("SELECT name, value FROM {}.{} WHERE id = 2", schema, table), &[])
        .await
        .unwrap();

    assert_eq!(row.get::<_, String>(0), "updated_name");
    let val: f64 = row.get(1);
    assert!((val - 999.99).abs() < 0.001);

    // Verify other rows unchanged
    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, 5);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test apply_change for DELETE operations.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_apply_change_delete() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();
    sql::insert_simple_rows(&client, &schema, &table, 5).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Apply DELETE for id=3
    let event = ChangeEvent {
        position: ReplicationPosition::MIN,
        transaction_id: Some(1),
        timestamp: None,
        operation: ChangeOperation::Delete,
        table: TableRef::new(&schema, &table),
        columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
        old_row: Some(Row::new(vec![
            Value::Int32(3),
            Value::Text("name_3".to_string()),
            Value::Float64(4.5),
        ])),
        new_row: None,
    };

    writer.apply_change(&event).await.unwrap();

    // Verify row deleted
    let count: i64 = client
        .query_one(&format!("SELECT COUNT(*) FROM {}.{} WHERE id = 3", schema, table), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 0);

    // Verify total count
    let total = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(total, 4);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test transaction handling (begin/commit).
#[tokio::test]
#[ignore] // Requires Docker
async fn test_transaction_begin_commit() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Begin transaction
    writer.begin_transaction().await.unwrap();

    // Apply multiple changes
    for i in 0..3 {
        let event = ChangeEvent {
            position: ReplicationPosition::MIN,
            transaction_id: Some(1),
            timestamp: None,
            operation: ChangeOperation::Insert,
            table: TableRef::new(&schema, &table),
            columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
            old_row: None,
            new_row: Some(Row::new(vec![
                Value::Int32(i * 100),
                Value::Text(format!("tx_name_{}", i)),
                Value::Float64(i as f64),
            ])),
        };
        writer.apply_change(&event).await.unwrap();
    }

    // Commit transaction
    writer.commit_transaction().await.unwrap();

    // Verify all rows present
    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, 3);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test transaction rollback.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_transaction_rollback() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Begin transaction
    writer.begin_transaction().await.unwrap();

    // Apply an insert
    let event = ChangeEvent {
        position: ReplicationPosition::MIN,
        transaction_id: Some(1),
        timestamp: None,
        operation: ChangeOperation::Insert,
        table: TableRef::new(&schema, &table),
        columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
        old_row: None,
        new_row: Some(Row::new(vec![
            Value::Int32(999),
            Value::Text("should_rollback".to_string()),
            Value::Float64(0.0),
        ])),
    };
    writer.apply_change(&event).await.unwrap();

    // Rollback
    writer.rollback_transaction().await.unwrap();

    // Verify row was not committed
    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, 0);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test progress save and load.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_progress_save_load() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    // Ensure table to create progress tracking table
    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Save progress
    let mut progress = Progress::new();
    progress.state = scry_backfill_core::protocol::BackfillState::Snapshotting;
    progress.current_table = Some(TableRef::new(&schema, &table));
    progress.last_position = Some(ReplicationPosition::new(12345));
    progress.current_table_rows = 1000;

    writer.save_progress(&progress).await.unwrap();

    // Load progress
    let loaded = writer.load_progress().await.unwrap();
    assert!(loaded.is_some());
    let loaded = loaded.unwrap();

    assert!(matches!(loaded.state, scry_backfill_core::protocol::BackfillState::Snapshotting));
    assert_eq!(loaded.current_table_rows, 1000);
    assert!(loaded.last_position.is_some());
    assert_eq!(loaded.last_position.unwrap().value, 12345);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test progress load when no progress exists.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_progress_load_none() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Load without saving should return None
    let loaded = writer.load_progress().await.unwrap();
    assert!(loaded.is_none());

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test apply_changes batch operation.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_apply_changes_batch() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "name".to_string(), position: 2, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "value".to_string(), position: 3, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };
    writer.ensure_table(&metadata).await.unwrap();

    // Create batch of changes
    let events: Vec<ChangeEvent> = (0..10)
        .map(|i| ChangeEvent {
            position: ReplicationPosition::MIN,
            transaction_id: Some(1),
            timestamp: None,
            operation: ChangeOperation::Insert,
            table: TableRef::new(&schema, &table),
            columns: vec!["id".to_string(), "name".to_string(), "value".to_string()],
            old_row: None,
            new_row: Some(Row::new(vec![
                Value::Int32(i),
                Value::Text(format!("batch_{}", i)),
                Value::Float64(i as f64),
            ])),
        })
        .collect();

    let result = writer.apply_changes(events).await.unwrap();
    assert_eq!(result.rows_written, 10);

    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, 10);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test creating table with composite primary key.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_ensure_table_composite_pk() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "order_id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "item_id".to_string(), position: 2, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "quantity".to_string(), position: 3, data_type: "integer".to_string(), nullable: false, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["order_id".to_string(), "item_id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    // Verify primary key constraint
    let pk_cols: Vec<String> = client
        .query(
            r#"
            SELECT a.attname
            FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            JOIN pg_class c ON c.oid = i.indrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary
            ORDER BY array_position(i.indkey, a.attnum)
            "#,
            &[&schema, &table],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();

    assert_eq!(pk_cols, vec!["order_id", "item_id"]);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test load_progress when progress table does not exist (first run scenario).
///
/// This simulates the first-run scenario where load_progress() is called
/// before any ensure_table() call has created the progress table.
/// The function should return Ok(None) instead of an error.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_progress_load_before_table_exists() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    // Try to load progress BEFORE any ensure_table() call
    // This simulates the first-run scenario where the progress table doesn't exist
    let loaded = writer.load_progress().await.unwrap();

    // Should return None, not an error
    assert!(
        loaded.is_none(),
        "load_progress should return Ok(None) when progress table doesn't exist"
    );

    writer.disconnect().await.unwrap();
}
