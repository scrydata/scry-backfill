//! End-to-end integration tests for the snapshot workflow.
//!
//! These tests verify:
//! - Complete table snapshot from source
//! - Multiple table snapshots
//! - Large data volume handling
//! - Data integrity verification

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{SourceConnector, TableRef, Value};
use scry_backfill_pg::source::PostgresSourceConnector;

/// Full end-to-end snapshot of a simple table.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_simple_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let source_schema = test_data::unique_schema();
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

    // Connect source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Get source metadata
    let source_table = TableRef::new(&source_schema, table);
    let metadata = source.get_table_metadata(&source_table).await.unwrap();

    assert_eq!(metadata.table.name, table);
    assert_eq!(metadata.columns.len(), 4); // id, email, name, created_at

    // Snapshot source table
    let mut stream = source.snapshot_table(&source_table).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 100);

    // Verify data integrity
    for row in &rows {
        // email column (second column)
        if let Value::Text(email) = &row.values[1] {
            assert!(email.contains("@example.com"));
        }
        // name column (third column)
        if let Value::Text(name) = &row.values[2] {
            assert!(name.starts_with("User "));
        }
    }

    source.disconnect().await.unwrap();

    // Cleanup
    sql::drop_schema(&client, &source_schema).await.unwrap();
}

/// Snapshot multiple tables in sequence.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_multi_table_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    // Create schema
    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();

    // Create multiple tables with data
    let tables = vec!["users", "orders", "products"];
    for table in &tables {
        client.execute(&format!(
            "CREATE TABLE {}.{} (id SERIAL PRIMARY KEY, name TEXT)",
            schema, table
        ), &[]).await.unwrap();

        for i in 0..50 {
            client.execute(&format!(
                "INSERT INTO {}.{} (name) VALUES ($1)",
                schema, table
            ), &[&format!("{}_{}", table, i)]).await.unwrap();
        }
    }

    // Connect source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Snapshot each table
    for table in &tables {
        let table_ref = TableRef::new(&schema, *table);
        let mut stream = source.snapshot_table(&table_ref).await.unwrap();

        let mut count = 0;
        while let Some(result) = stream.next().await {
            result.unwrap();
            count += 1;
        }

        assert_eq!(count, 50, "Table {} should have 50 rows", table);
    }

    source.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test large volume snapshot.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_e2e_large_volume_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = "large_table";
    let row_count = 50_000;
    let client = pg.client().await.expect("Should connect");

    // Create schema and table
    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.{} (id INTEGER PRIMARY KEY, data TEXT)",
        schema, table
    ), &[]).await.unwrap();

    // Bulk insert using generate_series
    client.execute(&format!(
        "INSERT INTO {}.{} SELECT i, repeat('x', 100) FROM generate_series(1, {}) AS i",
        schema, table, row_count
    ), &[]).await.unwrap();

    // Connect source
    let source_config = pg.source_config();
    let mut source = PostgresSourceConnector::new(source_config);
    source.connect().await.unwrap();

    // Snapshot table
    let table_ref = TableRef::new(&schema, table);
    let mut stream = source.snapshot_table(&table_ref).await.unwrap();

    let mut count = 0;
    while let Some(result) = stream.next().await {
        result.unwrap();
        count += 1;
    }

    assert_eq!(count, row_count, "Should read all {} rows", row_count);

    source.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}
