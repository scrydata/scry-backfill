//! End-to-end integration tests for the full snapshot workflow.
//!
//! These tests verify:
//! - Complete table snapshot from source to target
//! - Multiple table snapshots
//! - Large data volume handling
//! - Data integrity verification
//! - Error recovery scenarios

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{SourceConnector, TableRef, TargetWriter};
use scry_backfill_pg::source::PostgresSourceConnector;
use scry_backfill_pg::target::PostgresTargetWriter;

/// Full end-to-end snapshot of a simple table.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_simple_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "users";
    let client = pg.client().await.expect("Should connect");

    // Setup source table with data
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!(
        r#"CREATE TABLE {}.{} (
            id SERIAL PRIMARY KEY,
            email TEXT UNIQUE NOT NULL,
            name TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )"#,
        source_schema, table
    ), &[]).await.unwrap();

    for i in 0..100 {
        client.execute(&format!(
            "INSERT INTO {}.{} (email, name) VALUES ($1, $2)",
            source_schema, table
        ), &[&format!("user{}@example.com", i), &format!("User {}", i)]).await.unwrap();
    }

    // Create target schema (table will be auto-created)
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    // Connect source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Connect target
    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Get source metadata
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    // Prepare target table
    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Snapshot source table
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 100);

    // Write to target
    let result = target.write_batch(&target_table, rows).await.unwrap();
    assert_eq!(result.rows_written, 100);

    // Verify data integrity
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, target_count);

    // Verify specific values
    let source_row = client.query_one(&format!(
        "SELECT email, name FROM {}.{} WHERE id = 50", source_schema, table
    ), &[]).await.unwrap();
    let target_row = client.query_one(&format!(
        "SELECT email, name FROM {}.{} WHERE id = 50", target_schema, table
    ), &[]).await.unwrap();

    assert_eq!(source_row.get::<_, String>(0), target_row.get::<_, String>(0));
    assert_eq!(source_row.get::<_, String>(1), target_row.get::<_, String>(1));

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// End-to-end snapshot of multiple tables.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_multiple_tables() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    // Create source and target schemas
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    // Create multiple tables in source
    let tables = ["products", "orders", "customers"];
    for table in &tables {
        client.execute(&format!(
            "CREATE TABLE {}.{} (id INTEGER PRIMARY KEY, name TEXT, value NUMERIC(10,2))",
            source_schema, table
        ), &[]).await.unwrap();

        for i in 0..50 {
            client.execute(&format!(
                "INSERT INTO {}.{} VALUES ({}, '{}', {})",
                source_schema, table, i, format!("{}_item_{}", table, i), i as f64 * 10.0
            ), &[]).await.unwrap();
        }
    }

    // Connect source and target
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Snapshot each table
    for table in &tables {
        let source_table = TableRef::new(&source_schema, *table);
        let metadata = source.get_table_metadata(&source_table).await.unwrap();

        let target_table = TableRef::new(&target_schema, *table);
        let mut target_metadata = metadata.clone();
        target_metadata.table = target_table.clone();
        target.ensure_table(&target_metadata).await.unwrap();

        let mut stream = source.snapshot_table(&source_table).await.unwrap();
        let mut rows = Vec::new();
        while let Some(result) = stream.next().await {
            rows.push(result.unwrap());
        }

        let result = target.write_batch(&target_table, rows).await.unwrap();
        assert_eq!(result.rows_written, 50);
    }

    // Verify all tables
    for table in &tables {
        let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
        let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
        assert_eq!(source_count, target_count, "Mismatch in table {}", table);
    }

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// End-to-end snapshot with all data types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_all_types() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "all_types";
    let client = pg.client().await.expect("Should connect");

    // Create schemas
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    // Create source table with all common types
    client.execute(&format!(
        r#"CREATE TABLE {}.{} (
            id SERIAL PRIMARY KEY,
            col_bool BOOLEAN,
            col_int2 SMALLINT,
            col_int4 INTEGER,
            col_int8 BIGINT,
            col_float4 REAL,
            col_float8 DOUBLE PRECISION,
            col_numeric NUMERIC(12, 4),
            col_text TEXT,
            col_varchar VARCHAR(255),
            col_bytea BYTEA,
            col_date DATE,
            col_timestamp TIMESTAMP,
            col_timestamptz TIMESTAMPTZ,
            col_uuid UUID,
            col_json JSON,
            col_jsonb JSONB,
            col_int_array INTEGER[],
            col_text_array TEXT[]
        )"#,
        source_schema, table
    ), &[]).await.unwrap();

    // Insert diverse data
    client.execute(&format!(
        r#"INSERT INTO {}.{} (
            col_bool, col_int2, col_int4, col_int8,
            col_float4, col_float8, col_numeric,
            col_text, col_varchar, col_bytea,
            col_date, col_timestamp, col_timestamptz,
            col_uuid, col_json, col_jsonb,
            col_int_array, col_text_array
        ) VALUES
        (true, 32767, 2147483647, 9223372036854775807,
         3.14159, 2.718281828459045, 12345.6789,
         'Hello, World!', 'varchar test', E'\\x48656c6c6f',
         '2024-01-15', '2024-01-15 10:30:45', '2024-01-15 10:30:45+00',
         'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{{"key": "value"}}', '{{"key": "value"}}',
         ARRAY[1, 2, 3], ARRAY['a', 'b', 'c']),
        (false, -32768, -2147483648, -9223372036854775808,
         -3.14159, -2.718281828459045, -12345.6789,
         'Negative test', 'neg', E'\\x00010203',
         '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00+00',
         'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '[]', '{{}}',
         ARRAY[]::INTEGER[], ARRAY[]::TEXT[]),
        (NULL, NULL, NULL, NULL,
         NULL, NULL, NULL,
         NULL, NULL, NULL,
         NULL, NULL, NULL,
         NULL, NULL, NULL,
         NULL, NULL)
        "#,
        source_schema, table
    ), &[]).await.unwrap();

    // Connect source and target
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Get metadata and setup target
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Snapshot
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Write to target
    let result = target.write_batch(&target_table, rows).await.unwrap();
    assert_eq!(result.rows_written, 3);

    // Verify counts match
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, target_count);

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// End-to-end snapshot with large data volume.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_large_volume() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "large_table";
    let client = pg.client().await.expect("Should connect");

    // Create schemas
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    // Create source table
    client.execute(&format!(
        "CREATE TABLE {}.{} (id INTEGER PRIMARY KEY, data TEXT, value NUMERIC(12,4))",
        source_schema, table
    ), &[]).await.unwrap();

    // Insert 10,000 rows using bulk insert
    let row_count = 10_000;
    for batch_start in (0..row_count).step_by(1000) {
        let values: Vec<String> = (batch_start..batch_start.min(row_count) + 1000)
            .map(|i| format!("({}, 'data_{}_{:032}', {:.4})", i, i, i, i as f64 * 0.01))
            .collect();
        client.execute(&format!(
            "INSERT INTO {}.{} VALUES {}",
            source_schema, table, values.join(", ")
        ), &[]).await.unwrap();
    }

    // Connect source and target
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Setup target
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Snapshot in batches (like real orchestrator would)
    let batch_size = 1000;
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut batch = Vec::with_capacity(batch_size);
    let mut total_written = 0u64;

    while let Some(result) = stream.next().await {
        batch.push(result.unwrap());

        if batch.len() >= batch_size {
            let result = target.write_batch(&target_table, batch).await.unwrap();
            total_written += result.rows_written;
            batch = Vec::with_capacity(batch_size);
        }
    }

    // Write remaining rows
    if !batch.is_empty() {
        let result = target.write_batch(&target_table, batch).await.unwrap();
        total_written += result.rows_written;
    }

    assert_eq!(total_written, row_count as u64);

    // Verify
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, target_count);
    assert_eq!(source_count, row_count as i64);

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// End-to-end snapshot using DatabaseEvent format.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_database_events() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "event_test";
    let client = pg.client().await.expect("Should connect");

    // Create schemas and source table
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    sql::create_simple_table(&client, &source_schema, table).await.unwrap();
    sql::insert_simple_rows(&client, &source_schema, table, 50).await.unwrap();

    // Connect source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Connect target
    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Setup target
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Use the DatabaseEvent streaming API
    let mut stream = source.snapshot_table_events(&source_table).await.unwrap();
    let mut events = Vec::new();
    while let Some(result) = stream.next().await {
        events.push(result.unwrap());
    }

    assert_eq!(events.len(), 50);

    // Write using the DatabaseEvent batch API
    let result = target.write_database_events_batch(&target_table, events).await.unwrap();
    assert_eq!(result.rows_written, 50);

    // Verify
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, target_count);

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// Test snapshot with table that has composite primary key.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_composite_pk() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "order_items";
    let client = pg.client().await.expect("Should connect");

    // Create schemas
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    // Create table with composite PK
    client.execute(&format!(
        r#"CREATE TABLE {}.{} (
            order_id INTEGER,
            item_id INTEGER,
            quantity INTEGER NOT NULL,
            price NUMERIC(10, 2) NOT NULL,
            PRIMARY KEY (order_id, item_id)
        )"#,
        source_schema, table
    ), &[]).await.unwrap();

    // Insert data
    for order in 1..=10 {
        for item in 1..=5 {
            client.execute(&format!(
                "INSERT INTO {}.{} VALUES ({}, {}, {}, {})",
                source_schema, table, order, item, item * 2, item as f64 * 10.99
            ), &[]).await.unwrap();
        }
    }

    // Connect source and target
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Setup target
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    assert_eq!(metadata.primary_key.len(), 2);
    assert!(metadata.primary_key.contains(&"order_id".to_string()));
    assert!(metadata.primary_key.contains(&"item_id".to_string()));

    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Snapshot
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 50); // 10 orders * 5 items

    // Write
    let result = target.write_batch(&target_table, rows).await.unwrap();
    assert_eq!(result.rows_written, 50);

    // Verify
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, target_count);

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}

/// Test graceful handling when source table is empty.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_empty_table() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
    let target_schema = test_data::unique_schema();
    let table = "empty";
    let client = pg.client().await.expect("Should connect");

    // Create schemas and empty source table
    client.execute(&format!("CREATE SCHEMA {}", source_schema), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", target_schema), &[]).await.unwrap();

    sql::create_simple_table(&client, &source_schema, table).await.unwrap();
    // Don't insert any rows

    // Connect
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    let target_config = pg.target_config();
    let mut target = PostgresTargetWriter::new(target_config);
    target.connect().await.unwrap();

    // Setup target
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    let target_table = TableRef::new(&target_schema, table);
    let mut target_metadata = metadata.clone();
    target_metadata.table = target_table.clone();
    target.ensure_table(&target_metadata).await.unwrap();

    // Snapshot empty table
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 0);

    // Write empty batch
    let result = target.write_batch(&target_table, rows).await.unwrap();
    assert_eq!(result.rows_written, 0);

    // Verify both tables are empty
    let source_count = sql::count_rows(&client, &source_schema, table).await.unwrap();
    let target_count = sql::count_rows(&client, &target_schema, table).await.unwrap();
    assert_eq!(source_count, 0);
    assert_eq!(target_count, 0);

    source.disconnect().await.unwrap();
    target.disconnect().await.unwrap();
    sql::drop_schema(&client, &source_schema).await.unwrap();
    sql::drop_schema(&client, &target_schema).await.unwrap();
}
