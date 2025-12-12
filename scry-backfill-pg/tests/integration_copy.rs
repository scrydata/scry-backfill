//! Integration tests for PostgreSQL COPY binary protocol.
//!
//! These tests verify:
//! - COPY OUT (reading) via the source connector
//! - Binary format edge cases

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{SourceConnector, TableRef, Value};
use scry_backfill_pg::source::PostgresSourceConnector;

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

/// Test COPY OUT with a larger dataset.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_copy_out_large() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_simple_table(&client, &schema, &table).await.unwrap();
    sql::insert_simple_rows(&client, &schema, &table, 10000).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut count = 0;
    while let Some(result) = stream.next().await {
        result.expect("Should decode row");
        count += 1;
    }

    assert_eq!(count, 10000);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}
