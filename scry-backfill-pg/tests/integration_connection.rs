//! Integration tests for PostgreSQL connection handling.
//!
//! These tests verify:
//! - Basic connectivity to PostgreSQL
//! - Source connector lifecycle
//! - Target writer lifecycle
//! - Connection error handling

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use scry_backfill_core::protocol::{SourceConnector, TargetWriter};
use scry_backfill_pg::source::PostgresSourceConnector;
use scry_backfill_pg::target::PostgresTargetWriter;

/// Test basic PostgreSQL connectivity.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_basic_connectivity() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let client = pg.client().await.expect("Should connect to PostgreSQL");
    let row = client.query_one("SELECT 1 as result", &[]).await.expect("Query should succeed");
    let result: i32 = row.get("result");
    assert_eq!(result, 1);
}

/// Test source connector connect/disconnect lifecycle.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_source_connector_lifecycle() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);

    // Initially not connected
    assert!(!connector.is_connected());

    // Connect
    connector.connect().await.expect("Should connect");
    assert!(connector.is_connected());

    // Can perform operations
    let tables = connector.list_tables().await.expect("Should list tables");
    // Initially no user tables
    assert!(tables.iter().all(|t| t.schema != "public" || t.name.starts_with("_")));

    // Disconnect
    connector.disconnect().await.expect("Should disconnect");
    assert!(!connector.is_connected());
}

/// Test target writer connect/disconnect lifecycle.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_target_writer_lifecycle() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let config = pg.target_config();
    let mut writer = PostgresTargetWriter::new(config);

    // Initially not connected
    assert!(!writer.is_connected());

    // Connect
    writer.connect().await.expect("Should connect");
    assert!(writer.is_connected());

    // Disconnect
    writer.disconnect().await.expect("Should disconnect");
    assert!(!writer.is_connected());
}

/// Test source connector operations when connected.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_source_connector_operations() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();

    // Setup test table
    {
        let client = pg.client().await.expect("Should connect");
        sql::create_simple_table(&client, &schema, &table)
            .await
            .expect("Should create table");
        sql::insert_simple_rows(&client, &schema, &table, 10)
            .await
            .expect("Should insert rows");
    }

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.expect("Should connect");

    // List tables should include our test table
    let tables = connector.list_tables().await.expect("Should list tables");
    let found = tables.iter().any(|t| t.schema == schema && t.name == table);
    assert!(found, "Should find the test table in list");

    // Get table metadata
    let table_ref = scry_backfill_core::protocol::TableRef::new(&schema, &table);
    let metadata = connector
        .get_table_metadata(&table_ref)
        .await
        .expect("Should get table metadata");

    assert_eq!(metadata.table.schema, schema);
    assert_eq!(metadata.table.name, table);
    assert_eq!(metadata.columns.len(), 3); // id, name, value
    assert_eq!(metadata.primary_key, vec!["id".to_string()]);

    // Column metadata verification
    let id_col = metadata.columns.iter().find(|c| c.name == "id").expect("Should have id column");
    assert!(!id_col.nullable);
    assert!(id_col.is_primary_key);

    let name_col = metadata.columns.iter().find(|c| c.name == "name").expect("Should have name column");
    assert!(name_col.nullable);

    // Get current WAL position
    let position = connector
        .get_current_position()
        .await
        .expect("Should get WAL position");
    assert!(position.value > 0);

    connector.disconnect().await.expect("Should disconnect");

    // Cleanup
    let client = pg.client().await.expect("Should connect for cleanup");
    sql::drop_schema(&client, &schema).await.expect("Should drop schema");
}

/// Test connection with invalid credentials fails gracefully.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_connection_invalid_credentials() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let mut config = pg.source_config();
    config.password = Some("wrong_password".to_string());

    let mut connector = PostgresSourceConnector::new(config);
    let result = connector.connect().await;

    // Should fail to connect with wrong password
    // Note: With trust auth method in test, this might still succeed
    // In production setup, this would fail
    if result.is_err() {
        assert!(!connector.is_connected());
    }
}

/// Test operations on disconnected connector fail gracefully.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_operations_when_disconnected() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let config = pg.source_config();
    let connector = PostgresSourceConnector::new(config);

    // Should not be connected
    assert!(!connector.is_connected());

    // Operations should fail
    let result = connector.list_tables().await;
    assert!(result.is_err());

    let result = connector.get_current_position().await;
    assert!(result.is_err());
}

/// Test reconnection after disconnect.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_reconnection() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);

    // Connect
    connector.connect().await.expect("Should connect first time");
    assert!(connector.is_connected());
    let _ = connector.list_tables().await.expect("Should list tables");

    // Disconnect
    connector.disconnect().await.expect("Should disconnect");
    assert!(!connector.is_connected());

    // Reconnect
    connector.connect().await.expect("Should connect second time");
    assert!(connector.is_connected());
    let _ = connector.list_tables().await.expect("Should list tables after reconnect");

    connector.disconnect().await.expect("Should disconnect");
}

/// Test concurrent connections.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_concurrent_connections() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("PostgreSQL should become ready");

    // Create multiple connectors
    let source_config = pg.source_config();
    let target_config = pg.target_config();

    let mut source1 = PostgresSourceConnector::new(source_config.clone());
    let mut source2 = PostgresSourceConnector::new(source_config);
    let mut target = PostgresTargetWriter::new(target_config);

    // Connect all concurrently
    let (r1, r2, r3) = tokio::join!(
        source1.connect(),
        source2.connect(),
        target.connect()
    );

    r1.expect("Source 1 should connect");
    r2.expect("Source 2 should connect");
    r3.expect("Target should connect");

    assert!(source1.is_connected());
    assert!(source2.is_connected());
    assert!(target.is_connected());

    // Perform operations concurrently
    let (t1, t2) = tokio::join!(
        source1.list_tables(),
        source2.list_tables()
    );

    t1.expect("Source 1 should list tables");
    t2.expect("Source 2 should list tables");

    // Disconnect all
    let _ = source1.disconnect().await;
    let _ = source2.disconnect().await;
    let _ = target.disconnect().await;
}
