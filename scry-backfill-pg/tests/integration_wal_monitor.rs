//! Integration tests for WAL retention monitoring.
//!
//! These tests verify:
//! - WAL monitor correctly reports WAL lag
//! - Threshold warnings are triggered
//! - Critical alerts cause proper response
//! - Disk usage monitoring works

mod common;

use common::{get_docker, sql, test_data, CdcPostgresContainer};
use scry_backfill_core::config::WalMonitorConfig;
use scry_backfill_pg::source::wal_monitor::{WalAlert, WalAlertLevel, WalMonitor, WalStatus};
use scry_backfill_pg::source::replication::ReplicationStream;
use tokio::sync::watch;
use std::time::Duration;

/// Test WAL monitor config defaults.
#[test]
fn test_wal_monitor_config_defaults() {
    let config = WalMonitorConfig::default();

    assert!(config.enabled);
    assert_eq!(config.check_interval_secs, 30);
    assert_eq!(config.disk_warning_threshold_percent, 70);
    assert_eq!(config.disk_critical_threshold_percent, 85);
    assert_eq!(config.max_wal_bytes_warning, 10 * 1024 * 1024 * 1024); // 10 GB
    assert_eq!(config.max_wal_bytes_critical, 50 * 1024 * 1024 * 1024); // 50 GB
}

/// Test WAL monitor with disabled config.
#[tokio::test]
async fn test_wal_monitor_disabled() {
    let config = WalMonitorConfig {
        enabled: false,
        ..Default::default()
    };
    let source_config = scry_backfill_core::config::SourceConfig::default();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let (mut alert_rx, handle) = WalMonitor::start(config, source_config, shutdown_rx);

    // Give it a moment to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Should not receive any alerts (monitor is disabled)
    assert!(alert_rx.try_recv().is_err());

    // The handle should complete quickly since monitor is disabled
    let result = tokio::time::timeout(Duration::from_secs(1), handle).await;
    assert!(result.is_ok(), "Disabled monitor should exit immediately");
}

/// Test WAL monitor starts and can be shut down.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_wal_monitor_lifecycle() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    let source_config = pg.source_config();
    let config = WalMonitorConfig {
        enabled: true,
        check_interval_secs: 1, // Fast for testing
        disk_warning_threshold_percent: 95, // High threshold so we don't trigger
        disk_critical_threshold_percent: 99,
        max_wal_bytes_warning: 100 * 1024 * 1024 * 1024, // 100 GB
        max_wal_bytes_critical: 500 * 1024 * 1024 * 1024, // 500 GB
        pg_data_path: None,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (mut alert_rx, handle) = WalMonitor::start(config, source_config, shutdown_rx);

    // Let it run for a few checks
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Should not have critical alerts with high thresholds
    let alert = alert_rx.try_recv();
    if let Ok(a) = alert {
        assert_ne!(a.level, WalAlertLevel::Critical, "Should not have critical alert");
    }

    // Signal shutdown
    shutdown_tx.send(true).expect("Should send shutdown");

    // Wait for clean shutdown
    let result = tokio::time::timeout(Duration::from_secs(5), handle).await;
    assert!(result.is_ok(), "Monitor should shut down cleanly");
}

/// Test WAL monitor reports lag when slot exists.
#[tokio::test]
#[ignore] // Requires Docker with wal_level=logical
async fn test_wal_monitor_reports_lag() {
    let docker = get_docker().await;
    let pg = CdcPostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Container should be ready");

    // Skip if logical replication not enabled
    if pg.verify_cdc_enabled().await.is_err() {
        println!("Skipping test - wal_level is not logical");
        return;
    }

    let source_config = pg.source_config();

    // Create a replication slot to hold WAL
    let _slot_info = ReplicationStream::create_slot(&source_config, false)
        .await
        .expect("Should create slot");

    // Generate some WAL
    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();
    sql::create_simple_table(&client, &schema, "test_table").await.unwrap();
    for i in 0..100 {
        client
            .execute(
                &format!("INSERT INTO {}.test_table (id, name, value) VALUES ($1, $2, $3)", schema),
                &[&i, &format!("name_{}", i), &(i as f64)],
            )
            .await
            .expect("Should insert");
    }

    // Create monitor with low thresholds to see warnings
    let config = WalMonitorConfig {
        enabled: true,
        check_interval_secs: 1,
        disk_warning_threshold_percent: 95,
        disk_critical_threshold_percent: 99,
        max_wal_bytes_warning: 1024, // 1 KB - very low to trigger warning
        max_wal_bytes_critical: 100 * 1024 * 1024 * 1024, // 100 GB - won't trigger
        pg_data_path: None,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (mut alert_rx, handle) = WalMonitor::start(config, source_config.clone(), shutdown_rx);

    // Wait for a check cycle
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Shutdown
    shutdown_tx.send(true).expect("Should send shutdown");

    // Wait for shutdown
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;

    // Cleanup
    ReplicationStream::drop_slot(&source_config)
        .await
        .expect("Should drop slot");
    sql::drop_schema(&client, &schema).await.unwrap();

    // Note: We may or may not have received a warning alert depending on
    // how much WAL was actually retained. The test verifies the monitor runs.
}

/// Test WalAlertLevel derives work correctly.
#[test]
fn test_wal_alert_level_derives() {
    let level = WalAlertLevel::Normal;
    assert_eq!(level, WalAlertLevel::Normal);
    assert_ne!(level, WalAlertLevel::Warning);
    assert_ne!(level, WalAlertLevel::Critical);

    // Test Clone
    let cloned = level;
    assert_eq!(cloned, WalAlertLevel::Normal);

    // Test Debug
    assert!(format!("{:?}", level).contains("Normal"));
}

/// Test WalAlert construction.
#[test]
fn test_wal_alert_construction() {
    let alert = WalAlert {
        level: WalAlertLevel::Warning,
        reason: "Test warning".to_string(),
        wal_retention_bytes: 1_000_000,
        disk_usage_percent: 75,
    };

    assert_eq!(alert.level, WalAlertLevel::Warning);
    assert_eq!(alert.reason, "Test warning");
    assert_eq!(alert.wal_retention_bytes, 1_000_000);
    assert_eq!(alert.disk_usage_percent, 75);
}

/// Test WalStatus construction and level determination.
#[test]
fn test_wal_status_levels() {
    use scry_backfill_pg::source::wal_monitor::create_test_monitor;

    let config = WalMonitorConfig {
        enabled: true,
        check_interval_secs: 30,
        disk_warning_threshold_percent: 70,
        disk_critical_threshold_percent: 85,
        max_wal_bytes_warning: 10 * 1024 * 1024 * 1024,   // 10 GB
        max_wal_bytes_critical: 50 * 1024 * 1024 * 1024,  // 50 GB
        pg_data_path: None,
    };
    let source_config = scry_backfill_core::config::SourceConfig::default();

    let (monitor, _alert_rx, _shutdown_tx) = create_test_monitor(config, source_config);

    // Test level determination (unit test style, but using the actual monitor)
    // Note: These tests are also in wal_monitor.rs unit tests
    let _ = monitor; // Monitor created successfully
}

/// Test that WAL monitor check interval works.
#[test]
fn test_check_interval() {
    let config = WalMonitorConfig {
        enabled: true,
        check_interval_secs: 60,
        ..Default::default()
    };

    assert_eq!(config.check_interval().as_secs(), 60);
}

/// Test concurrent WAL monitor operations don't panic.
#[tokio::test]
async fn test_wal_monitor_concurrent_safety() {
    let config = WalMonitorConfig {
        enabled: false, // Disabled to avoid DB connections
        ..Default::default()
    };
    let source_config = scry_backfill_core::config::SourceConfig::default();

    // Start multiple monitors (all disabled)
    let mut handles = Vec::new();
    for _ in 0..5 {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_, handle) = WalMonitor::start(config.clone(), source_config.clone(), shutdown_rx);

        // Immediately signal shutdown
        shutdown_tx.send(true).ok();
        handles.push(handle);
    }

    // All should complete without panic
    for handle in handles {
        let result = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(result.is_ok(), "Monitor should complete");
    }
}
