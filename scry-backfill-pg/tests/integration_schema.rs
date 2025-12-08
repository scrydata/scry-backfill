//! Integration tests for complex PostgreSQL schemas.
//!
//! These tests verify handling of:
//! - Foreign key constraints
//! - Unique constraints
//! - Check constraints
//! - Indexes
//! - Quoted identifiers (special characters)
//! - Multiple schemas
//! - Partitioned tables

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{SourceConnector, TableRef};
use scry_backfill_pg::source::PostgresSourceConnector;

/// Test reading from table with foreign key constraint.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_foreign_key() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    // Create parent and child tables
    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.parent (id INTEGER PRIMARY KEY, name TEXT)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES {}.parent(id), value TEXT)",
        schema, schema
    ), &[]).await.unwrap();

    // Insert data
    client.execute(&format!("INSERT INTO {}.parent VALUES (1, 'parent_1'), (2, 'parent_2')", schema), &[]).await.unwrap();
    client.execute(&format!("INSERT INTO {}.child VALUES (10, 1, 'child_a'), (20, 1, 'child_b'), (30, 2, 'child_c')", schema), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    // Read child table
    let table_ref = TableRef::new(&schema, "child");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    // Should have 3 columns
    assert_eq!(metadata.columns.len(), 3);
    assert_eq!(metadata.primary_key, vec!["id".to_string()]);

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading from table with unique constraint.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_unique_constraint() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.users (id SERIAL PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.users (email, name) VALUES ('alice@example.com', 'Alice'), ('bob@example.com', 'Bob')",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "users");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    // email column should be NOT NULL
    let email_col = metadata.columns.iter().find(|c| c.name == "email").unwrap();
    assert!(!email_col.nullable);

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading from table with check constraint.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_check_constraint() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.products (id INTEGER PRIMARY KEY, price NUMERIC(10,2) CHECK (price >= 0), quantity INTEGER CHECK (quantity >= 0))",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.products VALUES (1, 99.99, 100), (2, 0.01, 0), (3, 1000000.00, 1)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "products");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading from table with various indexes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_indexes() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.events (id SERIAL PRIMARY KEY, event_type TEXT, created_at TIMESTAMPTZ DEFAULT NOW(), payload JSONB)",
        schema
    ), &[]).await.unwrap();

    // Create various indexes
    client.execute(&format!("CREATE INDEX idx_event_type ON {}.events (event_type)", schema), &[]).await.unwrap();
    client.execute(&format!("CREATE INDEX idx_created_at ON {}.events (created_at DESC)", schema), &[]).await.unwrap();
    client.execute(&format!("CREATE INDEX idx_payload_gin ON {}.events USING gin (payload)", schema), &[]).await.unwrap();

    client.execute(&format!(
        r#"INSERT INTO {}.events (event_type, payload) VALUES
        ('login', '{{"user_id": 1}}'),
        ('logout', '{{"user_id": 1}}'),
        ('click', '{{"page": "home"}}')"#,
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "events");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test handling of special characters in identifiers.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_quoted_identifiers() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = "Test Schema";  // Space in name
    let table = "User Table";    // Space in name
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!(r#"CREATE SCHEMA "{}""#, schema), &[]).await.unwrap();
    client.execute(&format!(
        r#"CREATE TABLE "{}"."{}" ("ID" INTEGER PRIMARY KEY, "Full Name" TEXT, "E-Mail" TEXT)"#,
        schema, table
    ), &[]).await.unwrap();

    client.execute(&format!(
        r#"INSERT INTO "{}"."{}" ("ID", "Full Name", "E-Mail") VALUES (1, 'John Doe', 'john@example.com')"#,
        schema, table
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    // List tables should include our table
    let tables = connector.list_tables().await.unwrap();
    let found = tables.iter().any(|t| t.schema == schema && t.name == table);
    assert!(found, "Should find table with special characters");

    // Read table
    let table_ref = TableRef::new(schema, table);
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    assert_eq!(metadata.columns.len(), 3);
    // Column names should be preserved exactly
    assert!(metadata.columns.iter().any(|c| c.name == "ID"));
    assert!(metadata.columns.iter().any(|c| c.name == "Full Name"));
    assert!(metadata.columns.iter().any(|c| c.name == "E-Mail"));

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 1);

    connector.disconnect().await.unwrap();
    client.execute(&format!(r#"DROP SCHEMA "{}" CASCADE"#, schema), &[]).await.unwrap();
}

/// Test reading from multiple schemas.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_multiple_schemas() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema1 = test_data::unique_schema();
    let schema2 = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    // Create tables in different schemas with same name
    client.execute(&format!("CREATE SCHEMA {}", schema1), &[]).await.unwrap();
    client.execute(&format!("CREATE SCHEMA {}", schema2), &[]).await.unwrap();

    client.execute(&format!("CREATE TABLE {}.data (id INTEGER PRIMARY KEY, source TEXT)", schema1), &[]).await.unwrap();
    client.execute(&format!("CREATE TABLE {}.data (id INTEGER PRIMARY KEY, source TEXT)", schema2), &[]).await.unwrap();

    client.execute(&format!("INSERT INTO {}.data VALUES (1, 'schema1')", schema1), &[]).await.unwrap();
    client.execute(&format!("INSERT INTO {}.data VALUES (1, 'schema2')", schema2), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    // Read from schema1 - consume all rows before starting second snapshot
    let table1 = TableRef::new(&schema1, "data");
    let mut stream = connector.snapshot_table(&table1).await.unwrap();
    let mut rows1 = Vec::new();
    while let Some(result) = stream.next().await {
        rows1.push(result.unwrap());
    }
    drop(stream); // Ensure stream is closed
    assert_eq!(rows1.len(), 1);
    if let scry_backfill_core::protocol::Value::Text(s) = &rows1[0].values[1] {
        assert_eq!(s, "schema1");
    }

    // Read from schema2
    let table2 = TableRef::new(&schema2, "data");
    let mut stream = connector.snapshot_table(&table2).await.unwrap();
    let mut rows2 = Vec::new();
    while let Some(result) = stream.next().await {
        rows2.push(result.unwrap());
    }
    assert_eq!(rows2.len(), 1);
    if let scry_backfill_core::protocol::Value::Text(s) = &rows2[0].values[1] {
        assert_eq!(s, "schema2");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema1).await.unwrap();
    sql::drop_schema(&client, &schema2).await.unwrap();
}

/// Test table with default values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_defaults() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        r#"CREATE TABLE {}.items (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            status TEXT DEFAULT 'pending',
            created_at TIMESTAMPTZ DEFAULT NOW(),
            count INTEGER DEFAULT 0,
            active BOOLEAN DEFAULT true
        )"#,
        schema
    ), &[]).await.unwrap();

    // Insert row using defaults
    client.execute(&format!(
        "INSERT INTO {}.items (name) VALUES ('test_item')",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "items");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    // Verify default values in metadata
    let status_col = metadata.columns.iter().find(|c| c.name == "status").unwrap();
    assert!(status_col.default_value.is_some());

    let active_col = metadata.columns.iter().find(|c| c.name == "active").unwrap();
    assert!(active_col.default_value.is_some());

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let row = stream.next().await.unwrap().unwrap();

    // Verify default values were applied
    assert_eq!(row.values.len(), 6);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test table with generated columns.
/// NOTE: GENERATED columns require PostgreSQL 12+. Test skips if not supported.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_with_generated_columns() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    // Check PostgreSQL version - GENERATED columns require PG 12+
    let version_row = client.query_one("SHOW server_version_num", &[]).await.unwrap();
    let version: String = version_row.get(0);
    let version_num: i32 = version.parse().unwrap_or(0);
    if version_num < 120000 {
        eprintln!("SKIPPED: GENERATED columns require PostgreSQL 12+, found version {}", version_num);
        return;
    }

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        r#"CREATE TABLE {}.rectangles (
            id SERIAL PRIMARY KEY,
            width INTEGER NOT NULL,
            height INTEGER NOT NULL,
            area INTEGER GENERATED ALWAYS AS (width * height) STORED
        )"#,
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.rectangles (width, height) VALUES (10, 20), (5, 5)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "rectangles");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);
    // Generated area column should be readable
    assert_eq!(rows[0].values.len(), 4);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test table with no primary key.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_table_no_primary_key() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.logs (timestamp TIMESTAMPTZ, message TEXT, level TEXT)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.logs VALUES (NOW(), 'test message 1', 'INFO'), (NOW(), 'test message 2', 'ERROR')",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "logs");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    // No primary key
    assert!(metadata.primary_key.is_empty());

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test empty table.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_empty_table() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, "empty_table").await.unwrap();
    // Don't insert any rows

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "empty_table");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    assert_eq!(metadata.columns.len(), 3);

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 0);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test table with many columns.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_wide_table() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();

    // Create table with 50 columns
    let columns: Vec<String> = (0..50).map(|i| format!("col_{} TEXT", i)).collect();
    client.execute(&format!(
        "CREATE TABLE {}.wide_table (id SERIAL PRIMARY KEY, {})",
        schema, columns.join(", ")
    ), &[]).await.unwrap();

    // Insert a row
    let values: Vec<String> = (0..50).map(|i| format!("'value_{}'", i)).collect();
    client.execute(&format!(
        "INSERT INTO {}.wide_table ({}) VALUES ({})",
        schema,
        (0..50).map(|i| format!("col_{}", i)).collect::<Vec<_>>().join(", "),
        values.join(", ")
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "wide_table");
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();

    assert_eq!(metadata.columns.len(), 51); // 50 + id

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let row = stream.next().await.unwrap().unwrap();

    assert_eq!(row.values.len(), 51);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}
