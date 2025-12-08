//! Integration tests for PostgreSQL COPY binary protocol.
//!
//! These tests verify:
//! - COPY OUT (reading) via the source connector
//! - COPY IN (writing) via the target writer
//! - Batch writes with COPY binary format
//! - Large table handling
//! - Binary format edge cases

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{
    ColumnMetadata, Row, SourceConnector, TableMetadata, TableRef, TargetWriter, Value,
};
use scry_backfill_pg::source::PostgresSourceConnector;
use scry_backfill_pg::target::PostgresTargetWriter;

/// Test basic COPY OUT operation via snapshot.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_out_basic() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();
    sql::insert_simple_rows(&client, &schema, &table, 100).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.expect("Should decode row"));
    }

    assert_eq!(rows.len(), 100);

    // Verify data integrity
    for (_i, row) in rows.iter().enumerate() {
        // id column
        if let Value::Int32(id) = &row.values[0] {
            assert!(*id >= 0 && *id < 100, "ID should be in range");
        }
        // name column
        if let Value::Text(name) = &row.values[1] {
            assert!(name.starts_with("name_"));
        }
        // value column
        if let Value::Float64(val) = &row.values[2] {
            assert!(*val >= 0.0);
        }
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY IN via write_batch for bulk inserts.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_in_basic() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    // Create rows to write
    let rows: Vec<Row> = (0..100)
        .map(|i| {
            Row::new(vec![
                Value::Int32(i),
                Value::Text(format!("name_{}", i)),
                Value::Float64(i as f64 * 1.5),
            ])
        })
        .collect();

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    // Ensure table exists in target (cache metadata)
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
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
            ColumnMetadata {
                name: "value".to_string(),
                position: 3,
                data_type: "double precision".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    // Write batch
    let table_ref = TableRef::new(&schema, &table);
    let result = writer.write_batch(&table_ref, rows).await.unwrap();

    assert_eq!(result.rows_written, 100);
    assert!(result.bytes_written > 0);
    assert_eq!(result.rows_failed, 0);
    assert!(result.errors.is_empty());

    // Verify data was written
    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, 100);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY roundtrip: read from source, write to target.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_roundtrip() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    // Create source table with data
    sql::create_simple_table(&client, &source_schema, &table).await.unwrap();
    sql::insert_simple_rows(&client, &source_schema, &table, 50).await.unwrap();

    // Create empty target table
    sql::create_simple_table(&client, &target_schema, &table).await.unwrap();

    // Read from source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let source_table = TableRef::new(&source_schema, &table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();
    let mut stream = source.snapshot_table(&source_table).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    source.disconnect().await.unwrap();
    assert_eq!(rows.len(), 50);

    // Write to target
    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    let target_table = TableRef::new(&target_schema, &table);
    let mut target_metadata = metadata;
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    let result = target.write_batch(&target_table, rows).await.unwrap();
    assert_eq!(result.rows_written, 50);

    target.disconnect().await.unwrap();

    // Verify data in target
    let count = sql::count_rows(&client, &target_schema, &table).await.unwrap();
    assert_eq!(count, 50);

    // Cleanup
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// Test COPY with large batches.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_large_batch() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    // Create a large batch of rows
    let row_count = 10_000;
    let rows: Vec<Row> = (0..row_count)
        .map(|i| {
            Row::new(vec![
                Value::Int32(i),
                Value::Text(format!("name_{:08}", i)), // Padded name
                Value::Float64(i as f64 * 0.001),
            ])
        })
        .collect();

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
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
            ColumnMetadata {
                name: "value".to_string(),
                position: 3,
                data_type: "double precision".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let result = writer.write_batch(&table_ref, rows).await.unwrap();

    assert_eq!(result.rows_written, row_count as u64);
    assert!(result.bytes_written > 0);

    // Verify
    let count = sql::count_rows(&client, &schema, &table).await.unwrap();
    assert_eq!(count, row_count as i64);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY with NULL values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_with_nulls() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    // Create rows with various NULL patterns
    let rows: Vec<Row> = vec![
        Row::new(vec![Value::Int32(1), Value::Text("name1".to_string()), Value::Float64(1.0)]),
        Row::new(vec![Value::Int32(2), Value::Null, Value::Float64(2.0)]),
        Row::new(vec![Value::Int32(3), Value::Text("name3".to_string()), Value::Null]),
        Row::new(vec![Value::Int32(4), Value::Null, Value::Null]),
    ];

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
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
            ColumnMetadata {
                name: "value".to_string(),
                position: 3,
                data_type: "double precision".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let result = writer.write_batch(&table_ref, rows).await.unwrap();
    assert_eq!(result.rows_written, 4);

    // Verify NULLs via read
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let mut stream = source.snapshot_table(&table_ref).await.unwrap();
    let mut read_rows = Vec::new();
    while let Some(result) = stream.next().await {
        read_rows.push(result.unwrap());
    }

    assert_eq!(read_rows.len(), 4);

    // Find row with id=4 (all nulls except id)
    let all_null_row = read_rows
        .iter()
        .find(|r| matches!(&r.values[0], Value::Int32(4)))
        .unwrap();
    assert!(matches!(&all_null_row.values[1], Value::Null));
    assert!(matches!(&all_null_row.values[2], Value::Null));

    source.disconnect().await.unwrap();
    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY with empty batch.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_empty_batch() {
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
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
            ColumnMetadata {
                name: "value".to_string(),
                position: 3,
                data_type: "double precision".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    // Write empty batch
    let table_ref = TableRef::new(&schema, &table);
    let result = writer.write_batch(&table_ref, vec![]).await.unwrap();

    assert_eq!(result.rows_written, 0);
    assert_eq!(result.bytes_written, 0);

    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY with various data types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_various_types() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    // Create table with various types
    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        r#"
        CREATE TABLE {}.{} (
            id INTEGER PRIMARY KEY,
            b BOOLEAN,
            i2 SMALLINT,
            i8 BIGINT,
            f4 REAL,
            f8 DOUBLE PRECISION,
            t TEXT,
            ba BYTEA
        )
        "#,
        schema, table
    ), &[]).await.unwrap();

    // Create rows with various types
    let rows: Vec<Row> = vec![
        Row::new(vec![
            Value::Int32(1),
            Value::Bool(true),
            Value::Int16(100),
            Value::Int64(9999999999i64),
            Value::Float32(3.14f32),
            Value::Float64(2.71828f64),
            Value::Text("hello".to_string()),
            Value::Bytes(vec![0x00, 0x01, 0x02]),
        ]),
        Row::new(vec![
            Value::Int32(2),
            Value::Bool(false),
            Value::Int16(-100),
            Value::Int64(-9999999999i64),
            Value::Float32(-3.14f32),
            Value::Float64(-2.71828f64),
            Value::Text("world".to_string()),
            Value::Bytes(vec![0xff, 0xfe, 0xfd]),
        ]),
    ];

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);
    writer.connect().await.unwrap();

    let metadata = TableMetadata {
        table: TableRef::new(&schema, &table),
        columns: vec![
            ColumnMetadata { name: "id".to_string(), position: 1, data_type: "integer".to_string(), nullable: false, is_primary_key: true, default_value: None },
            ColumnMetadata { name: "b".to_string(), position: 2, data_type: "boolean".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "i2".to_string(), position: 3, data_type: "smallint".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "i8".to_string(), position: 4, data_type: "bigint".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "f4".to_string(), position: 5, data_type: "real".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "f8".to_string(), position: 6, data_type: "double precision".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "t".to_string(), position: 7, data_type: "text".to_string(), nullable: true, is_primary_key: false, default_value: None },
            ColumnMetadata { name: "ba".to_string(), position: 8, data_type: "bytea".to_string(), nullable: true, is_primary_key: false, default_value: None },
        ],
        primary_key: vec!["id".to_string()],
        estimated_row_count: None,
    };

    writer.ensure_table(&metadata).await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let result = writer.write_batch(&table_ref, rows).await.unwrap();
    assert_eq!(result.rows_written, 2);

    // Verify via read
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let mut stream = source.snapshot_table(&table_ref).await.unwrap();
    let mut read_rows = Vec::new();
    while let Some(result) = stream.next().await {
        read_rows.push(result.unwrap());
    }

    assert_eq!(read_rows.len(), 2);

    // Verify first row values
    let row1 = read_rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    assert!(matches!(&row1.values[1], Value::Bool(true)));
    assert!(matches!(&row1.values[2], Value::Int16(100)));
    assert!(matches!(&row1.values[3], Value::Int64(9999999999)));
    if let Value::Float32(f) = &row1.values[4] {
        assert!((*f - 3.14f32).abs() < 0.001);
    }
    if let Value::Float64(f) = &row1.values[5] {
        assert!((*f - 2.71828f64).abs() < 0.00001);
    }
    assert!(matches!(&row1.values[6], Value::Text(s) if s == "hello"));
    assert!(matches!(&row1.values[7], Value::Bytes(b) if b == &vec![0x00, 0x01, 0x02]));

    source.disconnect().await.unwrap();
    writer.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test COPY from table with many rows for streaming behavior.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_streaming_large_table() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();

    // Insert many rows via SQL (faster for setup)
    let row_count = 5000;
    for chunk_start in (0..row_count).step_by(500) {
        let values: Vec<String> = (chunk_start..chunk_start.min(row_count) + 500)
            .map(|i| format!("({}, 'name_{}', {})", i, i, i as f64 * 0.1))
            .collect();
        client.execute(&format!(
            "INSERT INTO {}.{} (id, name, value) VALUES {}",
            schema, table, values.join(", ")
        ), &[]).await.unwrap();
    }

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    // Stream rows and count
    let mut count = 0;
    let mut first_row_received = false;
    let start = std::time::Instant::now();

    while let Some(result) = stream.next().await {
        let _ = result.expect("Should decode row");
        count += 1;

        if !first_row_received {
            first_row_received = true;
            // First row should come quickly (streaming behavior)
            assert!(start.elapsed().as_secs() < 5, "Streaming should start quickly");
        }
    }

    assert_eq!(count, row_count);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test multiple sequential COPY operations.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_sequential_operations() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");
    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();

    // Create multiple tables
    for i in 0..3 {
        sql::create_simple_table(&client, &schema, &format!("table_{}", i)).await.unwrap();
        sql::insert_simple_rows(&client, &schema, &format!("table_{}", i), 20).await.unwrap();
    }

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    // Snapshot each table sequentially
    for i in 0..3 {
        let table_ref = TableRef::new(&schema, &format!("table_{}", i));
        let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

        let mut count = 0;
        while let Some(result) = stream.next().await {
            let _ = result.unwrap();
            count += 1;
        }
        assert_eq!(count, 20);
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}
