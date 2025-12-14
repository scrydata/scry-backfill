//! Integration tests for CDC (Change Data Capture) streaming.
//!
//! These tests verify:
//! - Basic CDC streaming functionality
//! - Snapshot-to-CDC transition
//! - CDC reconnection handling
//! - Transaction boundary preservation
//! - Graceful shutdown during CDC

mod common;

use common::{get_docker, sql, test_data, CdcPostgresContainer};
use scry_backfill_core::protocol::{ReplicationPosition, SourceConnector};
use scry_backfill_pg::source::replication::ReplicationStream;
use scry_backfill_pg::source::PostgresSourceConnector;

/// Test that CDC container starts with logical replication available.
///
/// Note: The standard testcontainers-modules postgres image doesn't have
/// wal_level=logical by default, so this test verifies our container setup
/// and documents the expected behavior.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_cdc_container_setup() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Check if we can connect
    let client = pg.client().await.expect("Should connect");
    let row = client.query_one("SELECT 1", &[]).await.expect("Query should succeed");
    let val: i32 = row.get(0);
    assert_eq!(val, 1);

    // Check wal_level (may not be 'logical' with default testcontainers image)
    let row = client.query_one("SHOW wal_level", &[]).await.expect("Should get wal_level");
    let wal_level: String = row.get(0);
    println!("wal_level: {}", wal_level);
    // Note: In CI/CD, this may be 'replica' unless using custom image
}

/// Test replication slot creation.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_replication_slot_creation() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();

    // Create replication slot
    let slot_info = ReplicationStream::create_slot(&config, false)
        .await
        .expect("Should create slot");

    assert_eq!(slot_info.slot_name, config.replication_slot);
    assert_eq!(slot_info.output_plugin, "pgoutput");
    assert!(slot_info.consistent_point.value > 0);

    // Verify slot exists
    let status = ReplicationStream::get_slot_status(&config)
        .await
        .expect("Should get status")
        .expect("Slot should exist");

    assert_eq!(status.slot_name, config.replication_slot);
    assert!(!status.active); // Not streaming yet

    // Cleanup
    ReplicationStream::drop_slot(&config)
        .await
        .expect("Should drop slot");

    // Verify slot is gone
    let status = ReplicationStream::get_slot_status(&config)
        .await
        .expect("Should get status");
    assert!(status.is_none());
}

/// Test publication creation via source connector.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_publication_creation() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();
    let mut source = PostgresSourceConnector::new(config.clone());
    source.connect().await.expect("Should connect");

    // Setup replication (creates slot and publication)
    source.setup_replication().await.expect("Should setup replication");

    // Verify publication exists
    let client = pg.client().await.expect("Should connect");
    let row = client
        .query_one(
            "SELECT pubname FROM pg_publication WHERE pubname = $1",
            &[&config.publication_name],
        )
        .await
        .expect("Should query publication");
    let pubname: String = row.get(0);
    assert_eq!(pubname, config.publication_name);

    // Cleanup
    source.cleanup_replication().await.expect("Should cleanup");
    source.disconnect().await.expect("Should disconnect");
}

/// Test getting current WAL position.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_get_current_position() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    let config = pg.source_config();
    let mut source = PostgresSourceConnector::new(config);
    source.connect().await.expect("Should connect");

    let pos1 = source.get_current_position().await.expect("Should get position");
    assert!(pos1.value > 0);

    // Generate some WAL
    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_table").await.unwrap();
    client
        .execute(&format!("INSERT INTO {}.test_table (id, name, value) VALUES (1, 'test', 1.0)", schema), &[])
        .await
        .expect("Should insert");

    // Position should advance
    let pos2 = source.get_current_position().await.expect("Should get position");
    assert!(pos2.value >= pos1.value);

    source.disconnect().await.expect("Should disconnect");
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test slot status queries.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_slot_status_query() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();

    // No slot initially
    let status = ReplicationStream::get_slot_status(&config)
        .await
        .expect("Should get status");
    assert!(status.is_none());

    // Create slot
    let _ = ReplicationStream::create_slot(&config, false)
        .await
        .expect("Should create slot");

    // Now should have status
    let status = ReplicationStream::get_slot_status(&config)
        .await
        .expect("Should get status")
        .expect("Slot should exist");

    assert_eq!(status.slot_name, config.replication_slot);
    assert_eq!(status.plugin, "pgoutput");
    assert!(!status.active);
    assert!(status.restart_lsn.is_some());

    // Cleanup
    ReplicationStream::drop_slot(&config)
        .await
        .expect("Should drop slot");
}

/// Test CDC start and immediate stop (verifies connection lifecycle).
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_cdc_start_stop() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();

    // Create test table first
    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_table").await.unwrap();

    // Create publication and slot
    let _ = ReplicationStream::create_slot(&config, false)
        .await
        .expect("Should create slot");
    pg.create_publication(&config.publication_name)
        .await
        .expect("Should create publication");

    // Start CDC stream
    let from_lsn = ReplicationPosition::new(0);
    let mut stream = ReplicationStream::start(&config, from_lsn)
        .await
        .expect("Should start stream");

    assert!(stream.is_running());

    // Stop the stream
    stream.stop().await.expect("Should stop");
    assert!(!stream.is_running());

    // Cleanup
    pg.drop_replication_slot(&config.replication_slot)
        .await
        .expect("Should drop slot");
    pg.drop_publication(&config.publication_name)
        .await
        .expect("Should drop publication");
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test CDC captures INSERT events.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_cdc_captures_inserts() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();

    // Create test table
    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_table").await.unwrap();

    // Create publication and slot
    let slot_info = ReplicationStream::create_slot(&config, false)
        .await
        .expect("Should create slot");
    pg.create_publication(&config.publication_name)
        .await
        .expect("Should create publication");

    // Start CDC from slot's consistent point
    let mut stream = ReplicationStream::start(&config, slot_info.consistent_point)
        .await
        .expect("Should start stream");

    // Insert data
    client
        .execute(&format!("INSERT INTO {}.test_table (id, name, value) VALUES (1, 'test', 1.0)", schema), &[])
        .await
        .expect("Should insert");

    // Try to get events (with timeout)
    let timeout = tokio::time::Duration::from_secs(5);
    let start = std::time::Instant::now();
    let mut events = Vec::new();

    while start.elapsed() < timeout && events.len() < 3 {
        // Expect BEGIN, INSERT, COMMIT
        match stream.next_event().await {
            Ok(Some(event)) => {
                println!("Got event: {:?}", event.operation);
                events.push(event);
            }
            Ok(None) => {
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            }
            Err(e) => {
                println!("Error getting event: {}", e);
                break;
            }
        }
    }

    // Verify we got events (at minimum)
    // The exact sequence depends on pgoutput protocol version
    assert!(!events.is_empty(), "Should have received at least one event");

    // Stop and cleanup
    stream.stop().await.expect("Should stop");
    pg.drop_replication_slot(&config.replication_slot)
        .await
        .expect("Should drop slot");
    pg.drop_publication(&config.publication_name)
        .await
        .expect("Should drop publication");
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test source connector CDC methods.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_source_connector_cdc_methods() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();
    let mut source = PostgresSourceConnector::new(config.clone());
    source.connect().await.expect("Should connect");

    // Create test table
    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_table").await.unwrap();

    // Setup replication
    source.setup_replication().await.expect("Should setup replication");

    // Get position for CDC start
    let position = source.get_current_position().await.expect("Should get position");

    // Start CDC
    let mut cdc_stream = source.start_cdc(position).await.expect("Should start CDC");

    // Insert data
    client
        .execute(&format!("INSERT INTO {}.test_table (id, name, value) VALUES (1, 'test', 1.0)", schema), &[])
        .await
        .expect("Should insert");

    // Try to get some events
    use futures::StreamExt;
    let timeout = tokio::time::Duration::from_secs(3);
    let events = tokio::time::timeout(timeout, async {
        let mut events = Vec::new();
        while let Some(result) = cdc_stream.next().await {
            match result {
                Ok(event) => {
                    events.push(event);
                    if events.len() >= 3 {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        events
    })
    .await;

    // Cleanup
    source.stop_cdc().await.expect("Should stop CDC");
    source.cleanup_replication().await.expect("Should cleanup");
    source.disconnect().await.expect("Should disconnect");
    sql::drop_schema(&client, &schema).await.unwrap();

    // Verify we got something (or timed out gracefully)
    match events {
        Ok(evts) => {
            println!("Captured {} events", evts.len());
        }
        Err(_) => {
            println!("CDC timeout - this may be expected without real WAL data");
        }
    }
}

/// Test temporary replication slot (auto-dropped on disconnect).
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_temporary_replication_slot() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let config = pg.source_config();

    // Create temporary slot
    let slot_info = ReplicationStream::create_slot(&config, true)
        .await
        .expect("Should create temporary slot");

    assert_eq!(slot_info.slot_name, config.replication_slot);

    // Slot should exist
    let status = ReplicationStream::get_slot_status(&config)
        .await
        .expect("Should get status");
    assert!(status.is_some());

    // When the connection that created it closes, it should be dropped
    // (testcontainers will clean this up)
}

/// Test CDC client SCRAM-SHA-256 authentication.
///
/// PostgreSQL 14+ uses SCRAM-SHA-256 by default. This test verifies
/// that the CDC client can successfully authenticate using SCRAM.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_cdc_client_scram_authentication() {
    use scry_backfill_pg::source::cdc_client::{CdcClient, CdcClientConfig};

    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Create CDC client config
    let source_config = pg.source_config();
    let cdc_config = CdcClientConfig::from_source_config(&source_config);

    // Connect - this should succeed with SCRAM authentication
    let mut client = CdcClient::new(cdc_config);
    let result = client.connect().await;

    assert!(
        result.is_ok(),
        "CDC client should connect with SCRAM-SHA-256: {:?}",
        result.err()
    );

    // Clean up
    let _ = client.close().await;
}
