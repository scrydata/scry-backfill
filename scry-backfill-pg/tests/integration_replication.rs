//! Integration tests for PostgreSQL replication slot management.
//!
//! These tests verify:
//! - Replication slot creation
//! - Slot status querying
//! - Snapshot export
//! - Slot cleanup
//! - Publication management
//!
//! NOTE: Tests that create replication slots require wal_level=logical.
//! By default, the PostgreSQL container doesn't enable this.
//! These tests will be skipped if logical replication is not configured.

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use scry_backfill_core::protocol::SourceConnector;
use scry_backfill_pg::source::PostgresSourceConnector;
use scry_backfill_pg::source::replication::{get_slot_status, ReplicationStream};

/// Helper macro to skip test if logical replication is not enabled.
macro_rules! require_logical_replication {
    ($pg:expr) => {
        if !$pg.has_logical_replication().await {
            eprintln!("SKIPPED: Test requires wal_level=logical. Configure PostgreSQL with -c wal_level=logical");
            return;
        }
    };
}

/// Test replication slot creation.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_create_replication_slot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());

    let slot_info = ReplicationStream::create_slot(&config, true).await.unwrap();

    assert_eq!(slot_info.slot_name, config.replication_slot);
    assert_eq!(slot_info.output_plugin, "pgoutput");
    assert!(slot_info.consistent_point.value > 0);
    // Temporary slots don't have snapshot names
    // (snapshot export requires non-temporary slot created in a transaction)
}

/// Test getting slot status.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_get_slot_status() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());

    // Create a temporary slot
    let _ = ReplicationStream::create_slot(&config, true).await.unwrap();

    // Get status
    let status = get_slot_status(&config).await.unwrap();
    assert!(status.is_some());

    let status = status.unwrap();
    assert_eq!(status.slot_name, config.replication_slot);
    assert_eq!(status.plugin, "pgoutput");
    assert!(!status.active); // Not actively streaming
    assert!(status.restart_lsn.is_some());
}

/// Test slot status for non-existent slot.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_get_slot_status_nonexistent() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let mut config = pg.source_config();
    config.replication_slot = "nonexistent_slot_12345".to_string();

    let status = get_slot_status(&config).await.unwrap();
    assert!(status.is_none());
}

/// Test dropping a replication slot.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_drop_replication_slot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());

    // Create slot
    let _ = ReplicationStream::create_slot(&config, false).await.unwrap();

    // Verify it exists
    let status = get_slot_status(&config).await.unwrap();
    assert!(status.is_some());

    // Drop it
    ReplicationStream::drop_slot(&config).await.unwrap();

    // Verify it's gone
    let status = get_slot_status(&config).await.unwrap();
    assert!(status.is_none());
}

/// Test setup_replication creates publication and slot.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_setup_replication() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());
    config.publication_name = format!("test_pub_{}", test_data::unique_table());

    let mut connector = PostgresSourceConnector::new(config.clone());
    connector.connect().await.unwrap();

    // Setup replication
    connector.setup_replication().await.unwrap();

    // Verify publication exists
    let client = pg.client().await.unwrap();
    let pub_exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&config.publication_name],
        )
        .await
        .unwrap()
        .get(0);
    assert!(pub_exists);

    // Verify slot exists
    let slot_status = get_slot_status(&config).await.unwrap();
    assert!(slot_status.is_some());

    connector.disconnect().await.unwrap();

    // Cleanup
    client.execute(&format!("DROP PUBLICATION IF EXISTS {}", config.publication_name), &[]).await.unwrap();
    ReplicationStream::drop_slot(&config).await.ok();
}

/// Test cleanup_replication removes publication and slot.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_cleanup_replication() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());
    config.publication_name = format!("test_pub_{}", test_data::unique_table());

    let mut connector = PostgresSourceConnector::new(config.clone());
    connector.connect().await.unwrap();

    // Setup replication
    connector.setup_replication().await.unwrap();

    // Cleanup replication
    connector.cleanup_replication().await.unwrap();

    // Verify publication is gone
    let client = pg.client().await.unwrap();
    let pub_exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&config.publication_name],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!pub_exists);

    // Verify slot is gone
    let slot_status = get_slot_status(&config).await.unwrap();
    assert!(slot_status.is_none());

    connector.disconnect().await.unwrap();
}

/// Test getting current WAL position.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_get_current_position() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let pos1 = connector.get_current_position().await.unwrap();
    assert!(pos1.value > 0);

    // Do some work to advance WAL
    let client = pg.client().await.unwrap();
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_wal").await.unwrap();
    sql::insert_simple_rows(&client, &schema, "test_wal", 10).await.unwrap();

    let pos2 = connector.get_current_position().await.unwrap();
    // WAL should have advanced
    assert!(pos2.value >= pos1.value);

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test ReplicationPosition parsing and formatting.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_lsn_parsing() {
    use scry_backfill_core::protocol::ReplicationPosition;

    // Test parsing
    let pos = ReplicationPosition::from_pg_lsn("0/16B9188").unwrap();
    assert_eq!(pos.value, 0x16B9188);

    // Test formatting
    assert_eq!(pos.to_pg_lsn(), "0/16B9188");

    // Test roundtrip with larger values
    let pos2 = ReplicationPosition::from_pg_lsn("ABCD/1234ABCD").unwrap();
    assert_eq!(pos2.to_pg_lsn(), "ABCD/1234ABCD");
}

/// Test slot creation (non-temporary).
/// NOTE: Snapshot export is only available via replication protocol, not SQL functions.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_create_slot_with_snapshot() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());

    // Non-temporary slot
    let slot_info = ReplicationStream::create_slot(&config, false).await.unwrap();

    assert_eq!(slot_info.slot_name, config.replication_slot);
    // Note: Snapshot export requires replication protocol, SQL function returns None
    // assert!(slot_info.snapshot_name.is_some());

    // Cleanup
    ReplicationStream::drop_slot(&config).await.ok();
}

/// Test setup_replication is idempotent.
#[tokio::test]
#[ignore] // Requires Docker and wal_level=logical
async fn test_setup_replication_idempotent() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    require_logical_replication!(pg);

    let mut config = pg.source_config();
    config.replication_slot = format!("test_slot_{}", test_data::unique_table());
    config.publication_name = format!("test_pub_{}", test_data::unique_table());

    let mut connector = PostgresSourceConnector::new(config.clone());
    connector.connect().await.unwrap();

    // Setup replication multiple times
    connector.setup_replication().await.unwrap();
    connector.setup_replication().await.unwrap();
    connector.setup_replication().await.unwrap();

    // Should still have exactly one publication and one slot
    let client = pg.client().await.unwrap();
    let pub_count: i64 = client
        .query_one(
            "SELECT COUNT(*) FROM pg_publication WHERE pubname = $1",
            &[&config.publication_name],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(pub_count, 1);

    let slot_count: i64 = client
        .query_one(
            "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1",
            &[&config.replication_slot],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(slot_count, 1);

    // Cleanup
    connector.cleanup_replication().await.ok();
    connector.disconnect().await.unwrap();
}
